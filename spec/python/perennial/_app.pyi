# Perennial API v10, Python projection: configuration, the async app, caller transactions and the sub-surfaces.
# The library repeats a lost write and retries a passing fault by itself within `give_up_after` (5 s by default),
# always with the same run id. Only after that does a write give `Not...` (no try can have written) or `Maybe...` (one
# may have). Every call gives its outcome as a value; only a defect raises (`PerennialDefect`).

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum, StrEnum
from types import TracebackType
from typing import Final, Literal, LiteralString, Never, Protocol, Self, final, overload
from uuid import UUID
from zoneinfo import ZoneInfo

from ._codes import ServeDeploy, ServeInvalid, ServeTransient
from ._definitions import (
    AnyTask, AnyWorkflow, DatabaseStepTask, StartBy, Definitions, DurableFunction, Graph, Once, PublishedValue,
    Queue, Retention, SchedulePattern, Signal, Task,
)
from ._outcomes import (
    AttemptsReadOutcome, BatchSendOutcome, BatchStartOutcome, ChangeWaitOutcome, DatabaseTimeOutcome,
    DedupSignalOrStartOutcome, DedupSignalOutcome, WorkerDrainOutcome, DurableWaitOutcome, EndHooksReadOutcome, Err, FeedPositionOutcome,
    FeedReadOutcome, FeedRegisterOutcome, FeedUnregisterOutcome, GraphStepsReadOutcome, GraphWaitOutcome,
    HealthOutcome, HeldRerun, HeldKeyedRerun, HeldSend, HeldBatchSend, HeldKeyedBatchSend, HeldKeyedSend,
    HeldSignal, HeldSignalOrStart, HeldStart, HeldBatchStart, HeldKeyedBatchStart, HeldKeyedStart,
    HistoryReadOutcome, InputReadOutcome, KeyedBatchSendOutcome, KeyedBatchStartOutcome, KeyedSendOutcome,
    KeyedStartOutcome, KeyedTaskRerunOutcome, KeyedWorkflowRerunOutcome, LimitRunsReadOutcome, LimitReadOutcome,
    ListRunsOutcome, LiveCheckOutcome, MaybeBatchSent, MaybeBatchStarted, MaybeRerun, MaybeSent, MaybeSignaled,
    MaybeSignaledOrStarted, MaybeStarted, VersionMoveOutcome, NoWaitBatchSendOutcome, NoWaitBatchStartOutcome,
    NoWaitDedupSignalOrStartOutcome, NoWaitDedupSignalOutcome, NoWaitKeyedBatchSendOutcome,
    NoWaitKeyedBatchStartOutcome, NoWaitKeyedSendOutcome, NoWaitKeyedStartOutcome, NoWaitVersionMoveOutcome,
    NoWaitRepeatBatchSendOutcome, NoWaitRepeatBatchStartOutcome, NoWaitRepeatSendOutcome,
    NoWaitRepeatSignalOrStartOutcome, NoWaitRepeatSignalOutcome, NoWaitRepeatStartOutcome, NoWaitRequestEndOutcome,
    NoWaitSendOutcome, NoWaitSignalOrStartOutcome, NoWaitSignalOutcome, NoWaitStartOutcome, NoWaitTaskCancelOutcome,
    NoWaitUnblockOutcome, NoWaitWorkflowCommandOutcome, GraphStepEndHooksReadOutcome, GraphStepReadOutcome, Ok,
    OutboxInstallOutcome, OutputWaitOutcome, PublishedReadOutcome, PublishedWaitOutcome, QueueCommandOutcome,
    QueueReadOutcome, RegisteredWorkflowOutcome, RepeatBatchSendOutcome, RepeatBatchStartOutcome, RepeatSendOutcome,
    RepeatSignalOrStartOutcome, RepeatSignalOutcome, RepeatStartOutcome, RepeatTaskRerunOutcome,
    RepeatWorkflowRerunOutcome, ReplayTestOutcome, ReplyWaitOutcome, RequestEndOutcome, RunForKeyOutcome,
    ScheduleChangeOutcome, ScheduleCreateOutcome, ScheduleFireOutcome, ScheduleFiresReadOutcome, SchedulePauseOutcome,
    ScheduleRemoveOutcome, ScheduleReadOutcome, SendOutcome, LimitSetMaxOpenOutcome, SignalOrStartOutcome,
    TaskCommandOutcome, TaskStateReadOutcome,
    SignalOutcome, StartOutcome, StateReadOutcome, DurableStepEndHooksReadOutcome, DurableStepReadOutcome,
    DurableStepsReadOutcome, TaskCancelOutcome, TaskRerunOutcome, TaskWaitOutcome, TokenChangeWaitOutcome,
    TokenPublishedWaitOutcome, UnblockOutcome, WorkflowCommandOutcome, WorkflowRerunOutcome, WorkflowRunReadOutcome,
    MaybeKeyedSent, MaybeKeyedBatchSent, MaybeKeyedStarted, MaybeKeyedBatchStarted, MaybeKeyedSignaled,
    MaybeKeyedRerun, NoWaitRepeatKeyedSendOutcome, NoWaitRepeatKeyedBatchSendOutcome, NoWaitRepeatKeyedStartOutcome,
    NoWaitRepeatKeyedBatchStartOutcome, NoWaitRepeatKeyedSignalOutcome, RepeatKeyedSendOutcome,
    RepeatKeyedBatchSendOutcome, RepeatKeyedStartOutcome, RepeatKeyedBatchStartOutcome, RepeatKeyedSignalOutcome,
    RepeatKeyedTaskRerunOutcome, RepeatKeyedWorkflowRerunOutcome,
)
from ._reasons import (
    DeployError, InvalidCall, LostReplyCallAgain, LostReplyOnlyAsRepeat, Reason, ReasonCode, RetryCondition, TransientError,
)
from ._runs import (
    AnyDurableRunRef, AnyRunRef, AnyTaskRunRef, AnyWorkflowRunRef, CancelScope, ChangeToken, CreatedByNoRun,
    DurableFunctionStepReadEnd, DurableRunRef, FeedEvent, FeedPosition, FeedStart, GraphRunRef, GraphStepReadEnd,
    LimitPlace, OutputPosition, PageCursor, QuarantineId, QuarantineReason, RunEndKind, RunningSteps, SignalAwaitingReply, SignalSent, SignalWaitStepReadEnd, StepState, TaskRunId, TraceLink,
    TaskRunRef, TaskRunFacts, TaskRunStateCode, WorkerId, WorkflowRunId, WorkflowRunFacts, WorkflowRunStateCode,
)
from ._transaction_outcomes import (
    HeldAnswerOutcome, HeldBatchSendAnswer, HeldBatchStartAnswer, HeldKeyedBatchSendAnswer,
    HeldKeyedBatchStartAnswer, HeldKeyedRerunAnswer, HeldKeyedSendAnswer, HeldKeyedStartAnswer, HeldRerunAnswer,
    HeldSendAnswer, HeldSignalAnswer, HeldSignalOrStartAnswer, HeldStartAnswer, OutboxBatchSendOutcome,
    OutboxBatchStartOutcome, OutboxKeyedBatchSendOutcome, OutboxKeyedBatchStartOutcome, OutboxKeyedRerunOutcome,
    OutboxKeyedSendOutcome, OutboxKeyedStartOutcome, OutboxRerunOutcome, OutboxSendOutcome,
    OutboxSignalOrStartOutcome, OutboxSignalOutcome, OutboxStartOutcome, TxBatchSendOutcome, TxBatchStartOutcome,
    TxKeyedBatchSendOutcome, TxKeyedBatchStartOutcome, TxKeyedRerunOutcome, TxKeyedSendOutcome,
    TxKeyedStartOutcome, TxSendOutcome, TxSignalOrStartOutcome, TxSignalOutcome, TxStartOutcome,
    TxTaskRerunOutcome, TxWorkflowRerunOutcome,
)

# --- Configuration

@final
class IdleClose:
    """When a pool closes a connection that no call takes: `IdleClose.NEVER` or `IdleClose.after(wait)`."""
    NEVER: Final[IdleClose] = ...
    @staticmethod
    def after(wait: timedelta) -> IdleClose:
        """Close a pooled connection that waited this long for a call."""

@final
class Database:
    """The Perennial PostgreSQL database (never logged). Defaults: `pool_size` 15 (the most connections of the pool of the process); `acquire_timeout` 30 s; `recycle_after`
    30 min; `close_idle_after` 10 min; `tcp_user_timeout` 30 s; `log_statements` false. `pooler_session_url`: direct session URL when behind a
    transaction pooler. `log_statements`: log each SQL statement of the client as one INFO record on the `perennial.sql`
    logger."""
    def __init__(
        self, *, url: str, pool_size: int = 15, acquire_timeout: timedelta = ..., recycle_after: timedelta = ...,
        close_idle_after: IdleClose = ..., tcp_user_timeout: timedelta = ..., pooler_session_url: str | None = None, log_statements: bool = False,
    ) -> None: ...

@final
class RelayWake:
    """How a worker learns that an app database's outbox has new rows. Required.
    A relay that listens polls until its LISTEN works, when the database does not answer.
    `listen_on_database_url()`: LISTEN through the app database `url` (a worker refuses to start when `url` goes through a
    transaction pooler, where LISTEN does not work). `listen_on_session_url(url)`: LISTEN through a session-mode URL of the
    same database (never logged). `poll(every)`: no LISTEN; read the outbox every `every` (at least 100 ms, which keeps a
    busy poll off the app database)."""
    @staticmethod
    def listen_on_database_url() -> RelayWake: ...
    @staticmethod
    def listen_on_session_url(url: str) -> RelayWake: ...
    @staticmethod
    def poll(every: timedelta) -> RelayWake: ...

@final
class AppDatabase:
    """A separate application database; caller transactions on it defer every call into its outbox table.
    `url` is used by Perennial to relay outbox rows and run live checks (never logged). `relay_wake` is required.
    `schema`: the schema of the app database that holds the outbox table (1 to 63 bytes, the PostgreSQL name limit).
    `name`: `[a-z][a-z0-9_]{0,62}`; an app declares at most 64 app databases."""
    def __init__(self, name: str, *, url: str, relay_wake: RelayWake, schema: str = "public") -> None: ...

@final
class WorkflowPolicy:
    """Workflow execution policy for a worker. `wake_up_crash_limit` (required): the count of failed
    wake-ups that quarantines a run. These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses for a cause that stays, a stored row or an answer of the database that breaks its contract, and a value codec that fails on the value that ends the run. A stop, a lost worker and a database failure that can clear do not count. A wake-up that ran well starts the count again. Defaults: `wake_up_time_limit` 60 s (max wall time per wake-up); `wake_up_time_slice` 10 s (step
    flush cadence); `linger` 2 s (how long a wake-up keeps its seat for a
    task step, a child run or a signal; a due run or task that finds no free seat takes it at once; slice + linger < time limit).
    Bounds: `wake_up_crash_limit` 1 to 1,000 (also in `TestRuntime`); `wake_up_time_limit` 1 s to 1 h; `wake_up_time_slice` 1 s to 10 min; `linger` 0 to 60 s."""
    def __init__(
        self, *, wake_up_crash_limit: int, wake_up_time_limit: timedelta = ..., wake_up_time_slice: timedelta = ...,
        linger: timedelta = ...,
    ) -> None: ...

@final
class SharedAsyncProcesses:
    """Shared child processes running `async def` bodies on async seats. `count`, `seats_per_process`, and
    `max_drain_time` are required. If a shared child process dies without a known culprit, each attempt that was running
    in it ends `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` (in `PROCESS_LOSS_CODES`). It runs again only if its retry policy
    lists that code; the retry runs alone in an isolated child process. A worker with no `IsolatedProcesses` starts one
    for it, in the place of one shared seat. Bounds: `count` 1 to 1,024; `seats_per_process` 1 to 1,000."""
    def __init__(
        self, *, count: int, seats_per_process: int, max_drain_time: timedelta, database_step_connections: int | None = None,
        recycle_after_count: int | None = None, recycle_above_memory_bytes: int | None = None,
    ) -> None:
        """`database_step_connections`: connections per child for database steps. Not set: as many as the pool of the
        wake-ups has, when a workflow of the mode of the group runs a database step. 0 disables database steps: the
        check refuses such a workflow. `recycle_*`: recycle child after count or memory threshold."""

@final
class SharedThreadProcesses:
    """Shared child processes running blocking `def` bodies on thread seats; same rules as `SharedAsyncProcesses`, except `seats_per_process` is 1 to 256."""
    def __init__(
        self, *, count: int, seats_per_process: int, max_drain_time: timedelta, database_step_connections: int | None = None,
        recycle_after_count: int | None = None, recycle_above_memory_bytes: int | None = None,
    ) -> None: ...

@final
class IsolatedProcesses:
    """Dedicated child processes each running a single isolated attempt or workflow wake-up (`count`: 1 to 1,024)."""
    def __init__(
        self, *, count: int, recycle_after_count: int | None = None, recycle_above_memory_bytes: int | None = None
    ) -> None: ...

@final
class ChildProcessStart:
    """Hook run once in each new child process before any work, within `max_duration` (sync or async callable; failure or timeout stops the child and fails startup)."""
    def __init__(self, function: Callable[[], None | Awaitable[None]], *, max_duration: timedelta) -> None: ...

class ParentCpu(Enum):
    """Where the worker's parent process runs. `SHARED` (default): the operating system places it on any CPU.
    `OWN_CORE`: on Linux, the parent process gets a CPU core of its own, so its beats and claims stay on time while task
    bodies use the other cores. Refusals at deploy (`DeployError`): `WORKER_PLACEMENT_NOT_ON_LINUX`,
    `WORKER_ALLOWED_CPUS_UNREADABLE`, `WORKER_TOO_FEW_CORES_FOR_OWN_CORE`, `WORKER_CPU_TOPOLOGY_UNREADABLE`,
    `WORKER_THREADS_UNLISTED`, `WORKER_THREADS_ABOVE_MAXIMUM`, `WORKER_THREAD_CPUS_REFUSED`."""
    SHARED = "SHARED"
    OWN_CORE = "OWN_CORE"

class ChildPreload(Enum):
    """What the children of the worker share on Linux, before they load the app. The worker starts one preload process,
    which imports this once, and forks each child from it. On another platform each child starts as a new process and
    this setting changes nothing.

    - `LIBRARY` (the default): Perennial and its dependencies. Each child imports the app itself.
    - `APP`: the app too. The code of its modules runs once, in the preload process; a `ChildProcessStart` hook still
      runs in each child. Build a client or a connection in that hook and not at import. `serve()` refuses with
      `DeployError` `APP_PRELOAD_REFUSED` when the import of the app fails or leaves a thread or a socket open, and for
      a worker that your own program starts: only `perennial worker <app>` can share the app.
    - `NO_PRELOAD`: nothing. Each child starts as a new process, for example when code must patch a module before
      Perennial imports it."""
    LIBRARY = "LIBRARY"
    APP = "APP"
    NO_PRELOAD = "NO_PRELOAD"

@final
class Worker:
    """Worker profile run by `app.serve()`. Requires at least one child process group (`WORKER_HAS_NO_CHILD_PROCESSES`)
    and `workflows` when `Definitions.workflows` is non-empty (`WORKFLOW_POLICY_MISSING`). `prefetch_buffer`: attempts
    claimed ahead (`None`: none; incompatible with `Cluster.cluster_cap` of the definitions). Defaults: `claim_lease` 60 s (claim expiry);
    `beat_interval` 30 s (heartbeat cadence); `self_stop_after` 120 s (stop before lease expiry); `liveness_margin` 30 s
    (reaper grace beyond `self_stop_after`); `shutdown_wait_limit` 25 s (drain timeout). Bounds: `claim_lease` 1 s to 1 h;
    `beat_interval` 1 s to 2 min; `self_stop_after` 2 s to 1 h; `liveness_margin` 1 s to 10 min. `parent_cpu`
    (`ParentCpu.SHARED` by default): `ParentCpu.OWN_CORE` gives the parent process a CPU core of its own on Linux (see `ParentCpu`). `child_preload`
    (`ChildPreload.LIBRARY` by default): what the children share before they load the app, on Linux (see `ChildPreload`)."""
    def __init__(
        self, name: str, *, shared_async: SharedAsyncProcesses | None = None,
        shared_thread: SharedThreadProcesses | None = None, isolated: IsolatedProcesses | None = None,
        workflows: WorkflowPolicy | None = None, prefetch_buffer: int | None = None,
        child_process_start: ChildProcessStart | None = None, claim_lease: timedelta = ...,
        beat_interval: timedelta = ..., self_stop_after: timedelta = ..., liveness_margin: timedelta = ...,
        shutdown_wait_limit: timedelta = ..., parent_cpu: ParentCpu = ..., child_preload: ChildPreload = ...,
    ) -> None: ...

@final
class Scheduler:
    """In-process schedule runner; multiple schedulers never fire the same slot twice. `check_interval`: whole seconds,
    1 to 60 (default 1 s). A worker fires schedules, the ones of `Definitions.schedules` and the data schedules of the
    database (`schedules.create`), only when its app has `scheduler=`. `perennial check` gives the finding
    `WORKER_HAS_NO_SCHEDULER` for a worker that lists schedules and has none."""
    def __init__(self, *, check_interval: timedelta = ...) -> None: ...

class LogFormat(Enum):
    """Where the worker process and its child processes write the log records of the core (`Telemetry.logs`).

    - `TEXT` (the default): each record goes to Python `logging`, on the logger of its component (`perennial.worker`,
      `perennial.sql` and the others). Your `logging` configuration decides the levels, the handlers and the format.
    - `JSON`: each record is one JSON line on stderr, with the keys and the value forms of the Rust and TypeScript
      clients: `ts`, `level`, `logger`, `message`, `process`, the correlation fields (a run id as `to_text()` of the id
      gives it) and `exc`. The records do not reach the handlers, formatters or filters of Python `logging`. Your
      `logging` configuration still decides which records are written: the effective level of each `perennial.*` logger.
      The records that your own code logs stay with your `logging` configuration.
    """
    TEXT = "TEXT"
    JSON = "JSON"

@final
class MetricsEndpoint:
    """Where a worker serves its Prometheus metrics and its health probes (`/metrics`, `/livez`, `/readyz`).

    - `port`: a TCP port, 1 to 65,535.
    - `host`: the host name or IP address that it listens on, 1 to 253 bytes; an IPv6 address without brackets. With
      `localhost` (the default) only the same machine or container reaches it. `0.0.0.0` listens on every IPv4 address,
      for a Prometheus or a Kubernetes probe that comes from outside. The endpoint has no authentication.
    """
    def __init__(self, *, port: int, host: str = "localhost") -> None: ...

@final
class Telemetry:
    """Logging, the metrics endpoint of the worker, and OTLP trace export. Defaults: text logs, no endpoint, no export."""
    def __init__(
        self, *, logs: LogFormat = ..., metrics: MetricsEndpoint | None = None, otlp_trace_endpoint: str | None = None
    ) -> None: ...

class CodecRole(Enum):
    """Kind of stored value passed to `ValueCodec`."""
    INPUT = "INPUT"
    OUTPUT = "OUTPUT"
    ERROR_DATA = "ERROR_DATA"
    SIGNAL_PAYLOAD = "SIGNAL_PAYLOAD"
    REPLY = "REPLY"
    PUBLISHED_VALUE = "PUBLISHED_VALUE"
    RECORDED_VALUE = "RECORDED_VALUE"
    OUTPUT_CHUNK = "OUTPUT_CHUNK"
    STORED_SCHEDULE_INPUT = "STORED_SCHEDULE_INPUT"
    KEY_TEXT = "KEY_TEXT"
    MATCH_KEY_TEXT = "MATCH_KEY_TEXT"

@final
@dataclass(frozen=True)
class CodecScheduleRoot:
    """(`CodecRoot`) The root of a `STORED_SCHEDULE_INPUT`: the schedule's id, before any run exists."""
    id: UUID
    def to_text(self) -> str: ...

@final
@dataclass(frozen=True)
class CodecHeldCallRoot:
    """(`CodecRoot`) The root of the `SIGNAL_PAYLOAD` and `MATCH_KEY_TEXT` of a signal or signal-or-start held in a caller transaction: the call's id, until the relay delivers it and encodes it again for the receiving run's tree (a destroyed key at that decode answers the call `ValueErased`)."""
    id: UUID
    def to_text(self) -> str: ...

type CodecRoot = TaskRunId | WorkflowRunId | CodecScheduleRoot | CodecHeldCallRoot
"""The root of the tree whose key protects a value: a task run, a workflow run, a schedule, or a held call. Every member has `to_text()`, one text form for a codec that derives one key id and does not branch on the kind."""

@final
@dataclass(frozen=True)
class CodecContext:
    """Metadata passed to `ValueCodec`: value `role` and the `root` of its tree (one key per tree: erasure of a tree is one key destroyed)."""
    role: CodecRole
    root: CodecRoot

class ValueCodec(Protocol):
    """Encrypts or compresses stored values; every process must configure the same codec.
    An exception of `encode` or `decode` gives `DeployError(VALUE_CODEC_REFUSED)`; `decode` returning `None` gives `ValueErased`."""
    def encode(self, data: bytes, context: CodecContext) -> bytes: ...
    def decode(self, data: bytes, context: CodecContext) -> bytes | None:
        """Returns `None` when the encryption key has been destroyed (value erased)."""


# --- Checks

class CheckProblemCode(StrEnum):
    """The closed list of configuration, static-check and live-check problems and findings."""
    NODE_ID_REPEATED = "NODE_ID_REPEATED"
    NODE_ID_INVALID = "NODE_ID_INVALID"
    NODE_INPUT_TYPE_MISMATCH = "NODE_INPUT_TYPE_MISMATCH"
    NODE_VALUE_USED_OUTSIDE_INPUT = "NODE_VALUE_USED_OUTSIDE_INPUT"
    NODE_INPUT_NOT_A_DEPENDENCY = "NODE_INPUT_NOT_A_DEPENDENCY"
    NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR = "NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR"
    NODE_OF_ANOTHER_BUILDER = "NODE_OF_ANOTHER_BUILDER"
    QUORUM_ABOVE_DEPENDENCY_COUNT = "QUORUM_ABOVE_DEPENDENCY_COUNT"
    QUORUM_NOT_ABOVE_ZERO = "QUORUM_NOT_ABOVE_ZERO"
    GRAPH_TOO_MANY_NODES = "GRAPH_TOO_MANY_NODES"
    GRAPH_TOO_LARGE = "GRAPH_TOO_LARGE"
    GRAPH_JOIN_TREE_TOO_DEEP = "GRAPH_JOIN_TREE_TOO_DEEP"
    GRAPH_JOIN_TREE_TOO_LARGE = "GRAPH_JOIN_TREE_TOO_LARGE"
    GRAPH_BUILDER_READS_CLOCK = "GRAPH_BUILDER_READS_CLOCK"
    GRAPH_BUILDER_RAISED_ON_CHECK_INPUT = "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"
    SINK_NODE_NOT_IN_END_JOIN = "SINK_NODE_NOT_IN_END_JOIN"
    OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN = "OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN"
    RUN_LIMIT_KEY_OF_ANOTHER_INPUT = "RUN_LIMIT_KEY_OF_ANOTHER_INPUT"
    RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER = "RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER"
    RUN_LIMIT_WAIT_CYCLE = "RUN_LIMIT_WAIT_CYCLE"
    LIMITED_WORKFLOW_WITHOUT_DEADLINE = "LIMITED_WORKFLOW_WITHOUT_DEADLINE"
    SIGNAL_NAME_RESERVED = "SIGNAL_NAME_RESERVED"
    GRAPH_SIGNAL_WAIT_OF_END_REQUEST = "GRAPH_SIGNAL_WAIT_OF_END_REQUEST"
    SIGNAL_MATCH_KEY_MISSING = "SIGNAL_MATCH_KEY_MISSING"
    SIGNAL_MATCH_KEY_NOT_TAKEN = "SIGNAL_MATCH_KEY_NOT_TAKEN"
    SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE = "SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE"
    ERROR_CODE_TEXT_INVALID = "ERROR_CODE_TEXT_INVALID"
    ERROR_CODE_REPEATED = "ERROR_CODE_REPEATED"
    ERROR_CODE_RESERVED = "ERROR_CODE_RESERVED"
    TYPE_CANNOT_CROSS_WIRE = "TYPE_CANNOT_CROSS_WIRE"
    RETRY_CODE_NOT_DECLARED_BY_TASK = "RETRY_CODE_NOT_DECLARED_BY_TASK"
    RETRY_CODE_NAMED_TWICE = "RETRY_CODE_NAMED_TWICE"
    RETRY_ON_UNHANDLED_MAYBE_OUTCOME = "RETRY_ON_UNHANDLED_MAYBE_OUTCOME"
    VALUE_OUT_OF_BOUND = "VALUE_OUT_OF_BOUND"
    NAME_INVALID = "NAME_INVALID"
    DEFINITION_REFERENCED_NOT_LISTED = "DEFINITION_REFERENCED_NOT_LISTED"
    END_HOOK_TARGET_NOT_QUEUED_TASK = "END_HOOK_TARGET_NOT_QUEUED_TASK"
    SCHEDULE_TARGET_NOT_QUEUED_TASK = "SCHEDULE_TARGET_NOT_QUEUED_TASK"
    DEFINITION_LIST_ABOVE_MAXIMUM = "DEFINITION_LIST_ABOVE_MAXIMUM"
    DATABASE_URL_MALFORMED = "DATABASE_URL_MALFORMED"
    POOLER_SESSION_URL_EQUALS_DATABASE_URL = "POOLER_SESSION_URL_EQUALS_DATABASE_URL"
    WORKFLOW_POLICY_MISSING = "WORKFLOW_POLICY_MISSING"
    WORKER_HAS_NO_CHILD_PROCESSES = "WORKER_HAS_NO_CHILD_PROCESSES"
    WORKER_SERVES_NO_QUEUE = "WORKER_SERVES_NO_QUEUE"
    WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT = "WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT"
    SELF_STOP_NOT_ABOVE_BEAT_INTERVAL = "SELF_STOP_NOT_ABOVE_BEAT_INTERVAL"
    CLUSTER_CAP_WITH_PREFETCH = "CLUSTER_CAP_WITH_PREFETCH"
    TASK_NAME_REPEATED = "TASK_NAME_REPEATED"
    WORKFLOW_VERSION_LISTED_TWICE = "WORKFLOW_VERSION_LISTED_TWICE"
    QUEUE_NAME_REPEATED = "QUEUE_NAME_REPEATED"
    SIGNAL_NAME_REPEATED = "SIGNAL_NAME_REPEATED"
    SIGNAL_BUFFER_LIMIT_CONFLICT = "SIGNAL_BUFFER_LIMIT_CONFLICT"
    SIGNAL_MATCH_KEY_RULE_CONFLICT = "SIGNAL_MATCH_KEY_RULE_CONFLICT"
    PUBLISHED_VALUE_NAME_REPEATED = "PUBLISHED_VALUE_NAME_REPEATED"
    RUN_LIMIT_NAME_REPEATED = "RUN_LIMIT_NAME_REPEATED"
    SCHEDULE_NAME_REPEATED = "SCHEDULE_NAME_REPEATED"
    WORKFLOW_FORM_MISMATCH = "WORKFLOW_FORM_MISMATCH"
    SCHEDULE_INPUT_DOES_NOT_FIT = "SCHEDULE_INPUT_DOES_NOT_FIT"
    DURABLE_BODY_READS_CLOCK = "DURABLE_BODY_READS_CLOCK"
    DURABLE_BODY_READS_RANDOMNESS = "DURABLE_BODY_READS_RANDOMNESS"
    DURABLE_BODY_CALLS_NETWORK = "DURABLE_BODY_CALLS_NETWORK"
    DURABLE_BODY_CALLS_DATABASE = "DURABLE_BODY_CALLS_DATABASE"
    END_HOOK_INPUT_TYPE_MISMATCH = "END_HOOK_INPUT_TYPE_MISMATCH"
    END_HOOK_COUNT_ABOVE_MAXIMUM = "END_HOOK_COUNT_ABOVE_MAXIMUM"
    SIGNAL_NOT_DECLARED = "SIGNAL_NOT_DECLARED"
    PUBLISHED_VALUE_NOT_DECLARED = "PUBLISHED_VALUE_NOT_DECLARED"
    SLEEP_LONGER_THAN_DEADLINE = "SLEEP_LONGER_THAN_DEADLINE"
    NODE_DEFINITION_NOT_IN_DEFINITIONS = "NODE_DEFINITION_NOT_IN_DEFINITIONS"
    NODE_DEFINITION_NOT_IN_CANDIDATES = "NODE_DEFINITION_NOT_IN_CANDIDATES"
    NODE_QUEUE_NOT_IN_DEFINITIONS = "NODE_QUEUE_NOT_IN_DEFINITIONS"
    GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR = "GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR"
    CHILD_NESTING_CANNOT_END = "CHILD_NESTING_CANNOT_END"
    RUN_LIMIT_KEY_IS_NODE_REFERENCE = "RUN_LIMIT_KEY_IS_NODE_REFERENCE"
    NODE_INPUT_TOO_LARGE = "NODE_INPUT_TOO_LARGE"
    DURATION_NOT_ABOVE_ZERO = "DURATION_NOT_ABOVE_ZERO"
    CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES = "CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES"
    RETRY_POLICY_HAS_NO_CODES = "RETRY_POLICY_HAS_NO_CODES"
    INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT = "INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT"
    INLINE_STEP_OF_LIMITED_TASK = "INLINE_STEP_OF_LIMITED_TASK"
    DURABLE_BODY_READS_ENVIRONMENT = "DURABLE_BODY_READS_ENVIRONMENT"
    DURABLE_BODY_READS_FILE = "DURABLE_BODY_READS_FILE"
    DURABLE_BODY_UNORDERED_ITERATION = "DURABLE_BODY_UNORDERED_ITERATION"
    DURABLE_BODY_CONCURRENCY_PRIMITIVE = "DURABLE_BODY_CONCURRENCY_PRIMITIVE"
    DURABLE_BODY_SWALLOWS_SUSPEND = "DURABLE_BODY_SWALLOWS_SUSPEND"
    STEP_CALL_NOT_IN_DEFINITIONS = "STEP_CALL_NOT_IN_DEFINITIONS"
    INLINE_STEP_ISOLATION_REFUSED = "INLINE_STEP_ISOLATION_REFUSED"
    SENT_RUN_NOT_IN_DEFINITIONS = "SENT_RUN_NOT_IN_DEFINITIONS"
    END_HOOK_CYCLE = "END_HOOK_CYCLE"
    END_HOOK_TARGET_MAXIMUM_REACHED = "END_HOOK_TARGET_MAXIMUM_REACHED"
    RUN_LIMIT_KEY_ON_END_HOOK_TARGET = "RUN_LIMIT_KEY_ON_END_HOOK_TARGET"
    RECORD_FUNCTION_CALLS_ENGINE = "RECORD_FUNCTION_CALLS_ENGINE"
    RECORD_FUNCTION_DOES_IO = "RECORD_FUNCTION_DOES_IO"
    PATCH_NOT_DECLARED = "PATCH_NOT_DECLARED"
    NEW_SEGMENT_OF_ANOTHER_WORKFLOW = "NEW_SEGMENT_OF_ANOTHER_WORKFLOW"
    INLINE_STEP_TASK_PUBLISHES_VALUE = "INLINE_STEP_TASK_PUBLISHES_VALUE"
    APP_IMPORT_RAISED = "APP_IMPORT_RAISED"
    SCHEDULE_INPUT_TOO_LARGE = "SCHEDULE_INPUT_TOO_LARGE"
    VERSION_DEFINITION_CONFLICT = "VERSION_DEFINITION_CONFLICT"
    WORKFLOW_FORM_CONFLICT = "WORKFLOW_FORM_CONFLICT"
    VERSION_WITH_OPEN_RUNS_REMOVED = "VERSION_WITH_OPEN_RUNS_REMOVED"
    IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT = "IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT"
    STORED_OUTCOME_TYPE_CHANGED = "STORED_OUTCOME_TYPE_CHANGED"
    AWAITED_SIGNAL_REMOVED = "AWAITED_SIGNAL_REMOVED"
    SIGNAL_MATCH_KEY_RULE_CHANGED = "SIGNAL_MATCH_KEY_RULE_CHANGED"
    REFERENCED_TASK_REMOVED = "REFERENCED_TASK_REMOVED"
    BUILDER_WITH_PENDING_CHILD_CHANGED = "BUILDER_WITH_PENDING_CHILD_CHANGED"
    APP_DATABASE_OUTBOX_MISSING = "APP_DATABASE_OUTBOX_MISSING"
    APP_DATABASE_OUTBOX_SCHEMA_OLD = "APP_DATABASE_OUTBOX_SCHEMA_OLD"
    APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION = "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION"
    CONNECTIONS_ABOVE_SERVER_LIMIT = "CONNECTIONS_ABOVE_SERVER_LIMIT"
    WORKERS_DISAGREE_ON_TASK_MODE = "WORKERS_DISAGREE_ON_TASK_MODE"
    WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS = "WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS"
    WAITING_WORK_ON_UNSERVED_ROUTE = "WAITING_WORK_ON_UNSERVED_ROUTE"
    WORKERS_DISAGREE_ON_CLUSTER_SETTINGS = "WORKERS_DISAGREE_ON_CLUSTER_SETTINGS"
    WORKERS_DISAGREE_ON_SCHEDULES = "WORKERS_DISAGREE_ON_SCHEDULES"
    RUN_LIMIT_DEFINITION_CONFLICT = "RUN_LIMIT_DEFINITION_CONFLICT"
    RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL = "RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL"
    TASK_RUN_LIMIT_CONFLICT = "TASK_RUN_LIMIT_CONFLICT"
    SCHEDULE_NAME_OWNED_BY_DATA = "SCHEDULE_NAME_OWNED_BY_DATA"
    SCHEDULE_NAME_OWNED_BY_OTHER_SET = "SCHEDULE_NAME_OWNED_BY_OTHER_SET"
    CHILD_PROCESS_EXIT_NOT_SEEN = "CHILD_PROCESS_EXIT_NOT_SEEN"
    SYNCHRONOUS_REPLICATION_OFF = "SYNCHRONOUS_REPLICATION_OFF"
    STATEMENT_TIMEOUT_OFF = "STATEMENT_TIMEOUT_OFF"
    POOLED_SESSION_LACKS_PLANNER_SETTINGS = "POOLED_SESSION_LACKS_PLANNER_SETTINGS"
    DATABASE_SERVER_IDENTITY_NOT_VERIFIED = "DATABASE_SERVER_IDENTITY_NOT_VERIFIED"
    SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED = "SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED"
    VALUE_COMPRESSION_WITHOUT_LZ4 = "VALUE_COMPRESSION_WITHOUT_LZ4"
    IDLE_TRANSACTION_TIMEOUT_OFF = "IDLE_TRANSACTION_TIMEOUT_OFF"
    SHARED_LOCK_TABLE_SMALL_FOR_BATCHES = "SHARED_LOCK_TABLE_SMALL_FOR_BATCHES"
    VALUE_CODEC_CANNOT_DECODE = "VALUE_CODEC_CANNOT_DECODE"
    TASK_RUNS_WITHOUT_LIVE_WORKER = "TASK_RUNS_WITHOUT_LIVE_WORKER"
    TASK_RUNS_ALONE = "TASK_RUNS_ALONE"
    SCHEDULE_STORED_INPUT_DOES_NOT_FIT = "SCHEDULE_STORED_INPUT_DOES_NOT_FIT"
    GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS = "GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS"
    APP_DATABASE_IS_ENGINE_DATABASE = "APP_DATABASE_IS_ENGINE_DATABASE"
    APP_DATABASE_UNREADABLE = "APP_DATABASE_UNREADABLE"
    APP_DATABASE_RELAY_WITHOUT_LISTEN = "APP_DATABASE_RELAY_WITHOUT_LISTEN"
    SERVER_CONNECTION_LIMIT_UNREADABLE = "SERVER_CONNECTION_LIMIT_UNREADABLE"
    BODY_SOURCE_NOT_AVAILABLE = "BODY_SOURCE_NOT_AVAILABLE"
    BODY_SCAN_BOUND_REACHED = "BODY_SCAN_BOUND_REACHED"
    GRAPH_CHECK_INPUT_DOES_NOT_ENCODE = "GRAPH_CHECK_INPUT_DOES_NOT_ENCODE"
    OUTCOME_DISCARDED_WITHOUT_IGNORE = "OUTCOME_DISCARDED_WITHOUT_IGNORE"
    DECLARED_ERROR_IS_FINAL = "DECLARED_ERROR_IS_FINAL"
    CANCEL_GRACE_ON_BLOCKING_SHARED_TASK = "CANCEL_GRACE_ON_BLOCKING_SHARED_TASK"
    WORKER_HAS_NO_SEAT_FOR_TASK_MODE = "WORKER_HAS_NO_SEAT_FOR_TASK_MODE"
    WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS = "WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS"
    WORKER_HAS_NO_SCHEDULER = "WORKER_HAS_NO_SCHEDULER"
    TIME_ZONE_UNKNOWN = "TIME_ZONE_UNKNOWN"
    CRON_EXPRESSION_MALFORMED = "CRON_EXPRESSION_MALFORMED"
    DURATION_NOT_WHOLE_SECONDS = "DURATION_NOT_WHOLE_SECONDS"
    GRAPH_JOIN_WITHOUT_MEMBERS = "GRAPH_JOIN_WITHOUT_MEMBERS"
    GRAPH_JOIN_MEMBER_REPEATED = "GRAPH_JOIN_MEMBER_REPEATED"
    OUTPUT_NODE_HAS_NO_VALUE = "OUTPUT_NODE_HAS_NO_VALUE"
    NODE_VALUE_OF_NODE_WITHOUT_VALUE = "NODE_VALUE_OF_NODE_WITHOUT_VALUE"
    DURATION_NOT_WHOLE_DAYS = "DURATION_NOT_WHOLE_DAYS"
    TEXT_NOT_UTF8 = "TEXT_NOT_UTF8"
    APP_DATABASE_NAME_REPEATED = "APP_DATABASE_NAME_REPEATED"
    RECORD_UNION_MEMBERS_OVERLAP = "RECORD_UNION_MEMBERS_OVERLAP"
    UNION_MEMBERS_SHARE_JSON_FORM = "UNION_MEMBERS_SHARE_JSON_FORM"
    SCHEDULE_LIMIT_KEY_INVALID = "SCHEDULE_LIMIT_KEY_INVALID"
    WAIT_TARGETS_NOT_DECLARED = "WAIT_TARGETS_NOT_DECLARED"
    NAME_TEXT_INVALID = "NAME_TEXT_INVALID"
    """A name has a character, or a first character, that its form does not allow (a worker name, the name of an app database)."""
    ON_STOP_REQUEST_ON_SHARED_TASK = "ON_STOP_REQUEST_ON_SHARED_TASK"
    ERROR_DATA_MEMBER_RESERVED = "ERROR_DATA_MEMBER_RESERVED"
    """A shared task names what it does at a stop request (`on_stop_request`): only an isolated task has the choice."""
    ENDED_NODE_REQUIRED_BY_END_JOIN = "ENDED_NODE_REQUIRED_BY_END_JOIN"
    """A node of a graph waits for the end of another node (`ended()`), and `completes_when` needs that other node to
    complete: when it does not complete, the run ends and the waiting node never runs."""
    WAIT_TARGET_NOT_NAMED = "WAIT_TARGET_NOT_NAMED"
    """A body or a graph builder declares `other_targets` and has a call whose step, child or node target the check cannot
    name: a finding that names the call, because a missing entry of `other_targets` quarantines the run."""
    STOP_REQUEST_NOT_READ = "STOP_REQUEST_NOT_READ"
    """A task leaves a stop request to its body (`LEAVE_TO_BODY`), and the check finds no `stop_request` call in the
    body: a finding, because such a body runs to its end after a cancel."""
    WAIT_MEMBER_NAME_REPEATED = "WAIT_MEMBER_NAME_REPEATED"
    """Two members of one `wait_first` have the same name, so the answer cannot say which of them came first."""
    WAIT_MEMBER_NAME_NOT_LITERAL = "WAIT_MEMBER_NAME_NOT_LITERAL"
    """The name of a member of a `wait_first` is a computed value; write it as a text in the call."""
    WAIT_MEMBER_NAME_EMPTY = "WAIT_MEMBER_NAME_EMPTY"
    """The name of a member of a `wait_first` is an empty text."""
    WAIT_MEMBER_NAME_NOT_IDENTIFIER = "WAIT_MEMBER_NAME_NOT_IDENTIFIER"
    """The name of a member of a `wait_first` is no identifier: an ASCII letter or `_` first, then ASCII letters, digits
    or `_`, and not `_` alone."""
    WAIT_MEMBER_COUNT_ABOVE_MAXIMUM = "WAIT_MEMBER_COUNT_ABOVE_MAXIMUM"
    """A `wait_first` has more than 8 members in the call. `wait_first_list` takes a list of up to 10,000."""
    WAIT_MEMBER_LIST_NOT_LITERAL = "WAIT_MEMBER_LIST_NOT_LITERAL"
    """A `wait_first` takes its members from a list (`*members`). `wait_first_list` waits for a list."""
    HELD_CALLS_REFUSED = "HELD_CALLS_REFUSED"
    """Held calls were refused at their apply in the last 24 hours: a finding of `check --live` with the count of each code."""

@final
@dataclass(frozen=True)
class CheckSubject:
    """What a problem or a finding is about (a task, a workflow version, a schedule, a queue, a run limit, a setting),
    as the core writes it: `task charge`, `workflow order version 2`, `schedule nightly`. 1 to 1,024 bytes; a longer
    text is cut and ends with the truncation mark."""
    # The subject is its text (the core writes only text).
    text: str

class NoSourceCause(Enum):
    """Why a problem has no place in the user's source."""
    SERVER_SETTING = "SERVER_SETTING"
    RUNTIME_STATE = "RUNTIME_STATE"
    REMOVED_FROM_THIS_BUILD = "REMOVED_FROM_THIS_BUILD"
    BUILD_SETTING = "BUILD_SETTING"
    NOT_CAPTURED = "NOT_CAPTURED"

@final
@dataclass(frozen=True)
class SourceLocation:
    """A place in a source file of the user's program; `line` and `column` count from 1."""
    file: str
    line: int
    column: int

@final
@dataclass(frozen=True)
class NoSourceLocation:
    """A problem with no place in the user's source; `cause` says why."""
    cause: NoSourceCause

type ProblemLocation = SourceLocation | NoSourceLocation

@final
@dataclass(frozen=True)
class ConfigProblem:
    """One problem or finding that `create`, `check` or `ops.check_live` found. `remedy` is derived from `code`."""
    code: CheckProblemCode
    severity: Literal["PROBLEM", "FINDING"]
    subject: CheckSubject
    detail: str
    location: ProblemLocation

@final
class InvalidConfig(Reason):
    """`create` or `check` found problems in the configuration or the definitions (all at once, with no connection).
    `problems` lists each one. A finding (for example `BODY_SOURCE_NOT_AVAILABLE`) never refuses `create`."""
    @property
    def code(self) -> Literal[ReasonCode.INVALID_CONFIG]: ...
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_CALL_CHANGE]: ...
    @property
    def problems(self) -> tuple[ConfigProblem, *tuple[ConfigProblem, ...]]: ...

class DefaultedOption(Enum):
    """An option of a definition that has a default."""
    QUEUE = "QUEUE"
    RETRY = "RETRY"
    RETENTION = "RETENTION"
    CANCEL_GRACE = "CANCEL_GRACE"
    OUTPUT_LIMIT = "OUTPUT_LIMIT"

@final
@dataclass(frozen=True)
class UsedDefault:
    """A default that a definition uses: the option, and its value as `check` prints it (`default (priority 50)`,
    `none (at most one attempt)`, `7 days`, `forever`, `5 s`)."""
    option: DefaultedOption
    value: str

@final
@dataclass(frozen=True)
class DefinitionDefaults:
    """The defaults that one definition uses: at least one. `subject` is the task or the workflow version."""
    subject: CheckSubject
    used: tuple[UsedDefault, *tuple[UsedDefault, ...]]

@final
@dataclass(frozen=True)
class CheckPassed:
    """`check` found no problem that blocks a start. `findings` lists what does not block: a body that the check could
    not read (for example a body with no source), an outcome that a body drops, a target that the check cannot name
    beside an `other_targets`, and a stop request that a body does not ask for. `defaults` lists the defaults that
    each definition uses (queue, retry, retention, cancel grace), in the order of the definitions; `perennial check`
    prints one line for each: `[DEFAULT] queue (task charge): default (priority 50)`.
    """
    definitions: int
    builders_run: int
    findings: tuple[ConfigProblem, ...]
    defaults: tuple[DefinitionDefaults, ...]

def check(definitions: Definitions) -> Ok[CheckPassed] | Err[InvalidConfig]:
    """The checks of `perennial check`, with no worker and no database: the definitions, the graphs of the check inputs,
    retry policies, end hooks, run-limit keys, and the body scan (`_ = <perennial call>` included). It reads
    the source of the bodies."""

# --- Caller transactions

class AsyncDbConnection(Protocol):
    """An async driver connection in an open transaction. Perennial adapts `psycopg.AsyncConnection` and
    `asyncpg.Connection`; both have this positional form."""
    def execute(self, query: LiteralString, params: Sequence[object], /) -> Awaitable[object]: ...

@final
class StatementAnswer:
    """What a statement of a database step answers. `rows`: each row holds its values in column order; a statement with no
    result set answers no row. `row_count`: the rows that the command read or wrote, also when it answers none of them
    (`UPDATE` with no `RETURNING`); `None`: the command has no count (`CREATE TABLE`, `SET`)."""
    __match_args__ = ("rows", "row_count")
    @property
    def rows(self) -> tuple[tuple[object, ...], ...]: ...
    @property
    def row_count(self) -> int | None: ...

class StatementRefusalCode(StrEnum):
    """The rules of Perennial for a statement of a database step."""
    NO_OPEN_STEP = "NO_OPEN_STEP"
    """The body of the step has ended. The statement did not run."""
    TRANSACTION_CONTROL = "TRANSACTION_CONTROL"
    """The statement starts with a word that controls the transaction (`COMMIT`, `ROLLBACK`, `SAVEPOINT`). It did not run."""
    TRANSACTION_ABORTED = "TRANSACTION_ABORTED"
    """An earlier statement of the transaction failed, or an earlier call in it was refused, so the transaction can only
    roll back. The statement did not run."""
    STEP_TIMEOUT_PASSED = "STEP_TIMEOUT_PASSED"
    """The `timeout` of the step passed before the statement. It did not run, and the attempt ends with `TASK_TIMEOUT`."""
    WAKE_UP_STOPPED = "WAKE_UP_STOPPED"
    """The wake-up that runs the step passed its time limit, or its worker stopped it. The statement did not run. The next
    wake-up runs the body again, and this uses no attempt."""
    WORKFLOW_RUN_ENDING = "WORKFLOW_RUN_ENDING"
    """The run ends with its running steps (a cancel, a fail or its deadline). The statement did not run."""
    ANSWER_TOO_LARGE = "ANSWER_TOO_LARGE"
    """The statement ran and answered more than 10,000 rows."""
    COLUMN_TYPE_NOT_SUPPORTED = "COLUMN_TYPE_NOT_SUPPORTED"
    """The statement ran and answered a column of a type that no value holds. Cast the column in the statement
    (`ids::text`)."""
    PARAMETER_REFUSED = "PARAMETER_REFUSED"
    """A parameter has a type or a value that no statement takes. The statement did not run."""
    TIME_ZONE_MISSING = "TIME_ZONE_MISSING"
    """A `datetime` parameter has no time zone. The statement did not run."""

@final
class StatementRefusedByDatabase:
    """The database refused the statement. The transaction of the step can only roll back. `sqlstate`: the SQLSTATE that the
    database gave."""
    __match_args__ = ("sqlstate",)
    @property
    def sqlstate(self) -> str: ...

@final
class StatementConnectionLost:
    """The connection of the step was lost. Nothing of the transaction of the step
    commits, whatever the body does next. The step is not recorded and uses no attempt of its retry policy: the next
    wake-up runs its body again."""
    __match_args__ = ()

@final
class StatementRefusedByEngine:
    """Perennial refused the statement, or the answer of a statement that ran. `code`: the rule that it broke."""
    __match_args__ = ("code",)
    @property
    def code(self) -> StatementRefusalCode: ...

type StatementFailureCause = StatementRefusedByDatabase | StatementConnectionLost | StatementRefusedByEngine
"""Why a statement of a database step failed."""

@final
class DatabaseStatementFailed(Exception):
    """A statement of a database step that the database or Perennial refused, or that a lost connection ended. `execute` of
    the step connection raises it. `cause` says which of the three it is."""
    cause: StatementFailureCause

@final
class AsyncStepConnection:
    """The connection of an `async def` body of a database step: its statements run in the transaction of the step, which
    commits or rolls back with the step. A statement that controls the transaction (`COMMIT`, `ROLLBACK`, `SAVEPOINT`) is
    refused. A parameter is `None`, a `bool`, an `int`, a `float`, a `str`, a `bytes`, a `UUID`, a `datetime` with a time
    zone, or a `dict` or `list` (as `jsonb`). An answered value has one of these types: cast a column of another type in
    the statement (`ids::text`). One statement answers at most 10,000 rows."""
    async def execute(self, query: str, params: Sequence[object], /) -> StatementAnswer:
        """Runs one statement and answers its rows and the row count of its command."""

@final
class SendItem[In]:
    """One item of `send_batch`. It has no key: a keyed item goes to `send_batch_keyed`."""
    def __init__(
        self, input: In, *, start_by: StartBy | None = None, delay: timedelta | datetime | None = None,
        priority: int | None = None, retention: Retention | None = None, queue: Queue | None = None,
    ) -> None: ...
    def _input(self) -> In: ...

@final
class KeyedSendItem[In]:
    """One item of `send_batch_keyed`: an input and its key."""
    def __init__(
        self, input: In, *, key: Once, start_by: StartBy | None = None, delay: timedelta | datetime | None = None,
        priority: int | None = None, retention: Retention | None = None, queue: Queue | None = None,
    ) -> None: ...
    def _input(self) -> In: ...

@final
class StartItem[In]:
    """One item of `start_batch`. It has no key and no queue (a workflow call has no queue)."""
    def __init__(
        self, input: In, *, deadline: timedelta = ..., delay: timedelta | datetime | None = None,
        priority: int | None = None, retention: Retention | None = None,
    ) -> None: ...
    def _input(self) -> In: ...

@final
class KeyedStartItem[In]:
    """One item of `start_batch_keyed`: an input and its key."""
    def __init__(
        self, input: In, *, key: Once, deadline: timedelta = ..., delay: timedelta | datetime | None = None,
        priority: int | None = None, retention: Retention | None = None,
    ) -> None: ...
    def _input(self) -> In: ...

@final
class AsyncCallsNow:
    """`tx.now`: the calls that Perennial writes in the caller transaction (`...OnCommit`). The run exists if and only if
    the transaction commits, and a refusal comes before the commit. A new run with no key is written there: a send, a
    start, a batch of each, and a rerun. Every other call is in `tx.after_commit`. Nothing of the run executes at the
    call: a worker takes it after the commit."""
    async def send[In, T, E](
        self, task: Task[In, T, E], input: In, *, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> TxSendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> TxBatchSendOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def start[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> TxStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start[In, T](
        self, workflow: Graph[In, T], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> TxStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[StartItem[In]]
    ) -> TxBatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch[In, T](
        self, workflow: Graph[In, T], items: Sequence[StartItem[In]]
    ) -> TxBatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> TxTaskRerunOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def rerun[In, T, E](
        self, source: DurableRunRef[In, T, E], *, reason: str
    ) -> TxWorkflowRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def rerun[In, T](
        self, source: GraphRunRef[In, T], *, reason: str
    ) -> TxWorkflowRerunOutcome[GraphRunRef[In, T]]: ...

@final
class AsyncCallsAfterCommit:
    """`tx.after_commit`: the held calls (`...Held`). The transaction stores the call, and Perennial applies it after the
    commit. The apply can refuse the call when the transaction has already committed: `app.held_answer(held.call)` reads
    its answer. A rollback leaves no call."""
    async def send_keyed[In, T, E](
        self, task: Task[In, T, E], input: In, *, key: Once, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> TxKeyedSendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_batch_keyed[In, T, E](
        self, task: Task[In, T, E], items: Sequence[KeyedSendItem[In]]
    ) -> TxKeyedBatchSendOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def start_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> TxKeyedStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_keyed[In, T](
        self, workflow: Graph[In, T], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> TxKeyedStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[KeyedStartItem[In]]
    ) -> TxKeyedBatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch_keyed[In, T](
        self, workflow: Graph[In, T], items: Sequence[KeyedStartItem[In]]
    ) -> TxKeyedBatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, run: AnyWorkflowRunRef, payload: Signal[Never], *, match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> TxSignalOutcome[SignalSent]: ...
    @overload
    async def signal[R](
        self, run: AnyDurableRunRef, payload: Signal[R], *, match_key: str | None = None, dedup_key: str | None = None,
    ) -> TxSignalOutcome[SignalAwaitingReply[R]]: ...
    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[Never], *, key: Once,
        match_key: str | None = None, dedup_key: str | None = None,
    ) -> TxSignalOrStartOutcome[DurableRunRef[In, T, E], SignalSent]:
        """Held: signals the open run of `key`, or starts a new run with `key` and the signal when `key` names no run,
        after the commit. `dedup_key` is optional here: the commit decides whether the call exists, and
        `app.held_answer` reads it."""
    @overload
    async def signal_or_start[In, T](
        self, workflow: Graph[In, T], input: In, payload: Signal[Never], *, key: Once, match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> TxSignalOrStartOutcome[GraphRunRef[In, T], SignalSent]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[R], *, key: Once,
        match_key: str | None = None, dedup_key: str | None = None,
    ) -> TxSignalOrStartOutcome[DurableRunRef[In, T, E], SignalAwaitingReply[R]]: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> TxKeyedRerunOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: DurableRunRef[In, T, E], *, reason: str, key: Once
    ) -> TxKeyedRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def rerun_keyed[In, T](
        self, source: GraphRunRef[In, T], *, reason: str, key: Once
    ) -> TxKeyedRerunOutcome[GraphRunRef[In, T]]: ...

@final
class AsyncCallerTransaction[C: AsyncDbConnection = AsyncStepConnection]:
    """An open caller transaction on the Perennial database. Its two objects say when a call takes effect: `now` writes the
    call in the transaction, and `after_commit` holds the call, which Perennial applies after the commit. A failed call
    leaves the transaction able only to roll back; the commit of the caller decides, so there is no `Maybe...`. Usable as
    an async context manager; it never commits or rolls back."""
    @property
    def connection(self) -> C:
        """The driver connection, for the SQL of the application in this transaction."""
    @property
    def now(self) -> AsyncCallsNow:
        """The calls that are written in this transaction: `send`, `start`, `send_batch`, `start_batch` and `rerun`."""
    @property
    def after_commit(self) -> AsyncCallsAfterCommit:
        """The calls that Perennial applies after this transaction commits: every keyed call and every signal."""
    async def __aenter__(self) -> Self: ...
    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None: ...

@final
class AsyncOutboxCallsAfterCommit:
    """`tx.after_commit` of a transaction on an app database: every call writes one outbox row and is held (`...Held`).
    Perennial applies it on the Perennial database after the commit. The apply can refuse the call:
    `app.held_answer(held.call)` reads its answer."""
    async def send[In, T, E](
        self, task: Task[In, T, E], input: In, *, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> OutboxSendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_keyed[In, T, E](
        self, task: Task[In, T, E], input: In, *, key: Once, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> OutboxKeyedSendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> OutboxBatchSendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_batch_keyed[In, T, E](
        self, task: Task[In, T, E], items: Sequence[KeyedSendItem[In]]
    ) -> OutboxKeyedBatchSendOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def start[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> OutboxStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start[In, T](
        self, workflow: Graph[In, T], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> OutboxStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> OutboxKeyedStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_keyed[In, T](
        self, workflow: Graph[In, T], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> OutboxKeyedStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[StartItem[In]]
    ) -> OutboxBatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch[In, T](
        self, workflow: Graph[In, T], items: Sequence[StartItem[In]]
    ) -> OutboxBatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[KeyedStartItem[In]]
    ) -> OutboxKeyedBatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch_keyed[In, T](
        self, workflow: Graph[In, T], items: Sequence[KeyedStartItem[In]]
    ) -> OutboxKeyedBatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, run: AnyWorkflowRunRef, payload: Signal[Never], *, match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> OutboxSignalOutcome[SignalSent]: ...
    @overload
    async def signal[R](
        self, run: AnyDurableRunRef, payload: Signal[R], *, match_key: str | None = None, dedup_key: str | None = None,
    ) -> OutboxSignalOutcome[SignalAwaitingReply[R]]: ...
    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[Never], *, key: Once,
        match_key: str | None = None, dedup_key: str | None = None,
    ) -> OutboxSignalOrStartOutcome[DurableRunRef[In, T, E], SignalSent]:
        """Held: signals the open run of `key`, or starts a new run with `key` and the signal when `key` names no run,
        after the commit. `dedup_key` is optional here: the commit decides whether the call exists, and
        `app.held_answer` reads it."""
    @overload
    async def signal_or_start[In, T](
        self, workflow: Graph[In, T], input: In, payload: Signal[Never], *, key: Once, match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> OutboxSignalOrStartOutcome[GraphRunRef[In, T], SignalSent]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[R], *, key: Once,
        match_key: str | None = None, dedup_key: str | None = None,
    ) -> OutboxSignalOrStartOutcome[DurableRunRef[In, T, E], SignalAwaitingReply[R]]: ...
    @overload
    async def rerun[In, T, E](self, source: TaskRunRef[In, T, E], *, reason: str) -> OutboxRerunOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def rerun[In, T, E](
        self, source: DurableRunRef[In, T, E], *, reason: str
    ) -> OutboxRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def rerun[In, T](self, source: GraphRunRef[In, T], *, reason: str) -> OutboxRerunOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> OutboxKeyedRerunOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: DurableRunRef[In, T, E], *, reason: str, key: Once
    ) -> OutboxKeyedRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def rerun_keyed[In, T](
        self, source: GraphRunRef[In, T], *, reason: str, key: Once
    ) -> OutboxKeyedRerunOutcome[GraphRunRef[In, T]]: ...

@final
class AsyncOutboxTransaction[C: AsyncDbConnection = AsyncDbConnection]:
    """An open caller transaction on a separate app database. It has only `after_commit`: no call can be a part of the
    commit of another database. Usable as an async context manager; it never commits or rolls back."""
    @property
    def connection(self) -> C: ...
    @property
    def after_commit(self) -> AsyncOutboxCallsAfterCommit:
        """The calls that Perennial applies after this transaction commits."""
    async def __aenter__(self) -> Self: ...
    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None: ...

# --- Lists, sub-surfaces and operations

type OpenTaskRunState = Literal[
    TaskRunStateCode.WAITING, TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN, TaskRunStateCode.CLAIMED,
    TaskRunStateCode.RUNNING, TaskRunStateCode.CANCELLING,
]
type OpenWorkflowRunState = Literal[
    WorkflowRunStateCode.ACTIVE, WorkflowRunStateCode.PAUSED, WorkflowRunStateCode.ENDING,
]
NOT_COMPLETED_ENDS: Final[frozenset[RunEndKind]]
"""The ends of a run that did not complete: `FAILED`, `CANCELLED` and `DEADLINE_PASSED`."""

class ChildRuns(Enum):
    """Whether a list of ended workflow runs holds the child runs too."""
    INCLUDED = "INCLUDED"
    LEFT_OUT = "LEFT_OUT"

@final
class RunFilter:
    """The filter of `ops.list_runs`: one list for each question. A `task` or a `workflow` is a definition or a
    registered name. A workflow definition names one version, and a name names every version (`InvalidCall(NAME_INVALID)` for a wrong
    name). A set of states, ends or reasons that is left out is every one; an empty set is an `InvalidCall`. `before`
    holds only runs whose time is before that UTC time: the time of the id of an open run, the end of an ended run, and
    the start of the quarantine of a quarantined run."""
    @staticmethod
    def open_task_runs(
        *, task: AnyTask | str | None = None, states: frozenset[OpenTaskRunState] = ...,
        before: datetime | None = None,
    ) -> RunFilter:
        """The task runs that did not end, the newest first, the runs of steps included."""
    @staticmethod
    def ended_task_runs(
        *, task: AnyTask | str | None = None, ends: frozenset[RunEndKind] = ..., before: datetime | None = None,
    ) -> RunFilter:
        """The task runs that ended, the last end first. The runs of steps are left out: `steps_of` lists them.
        `ends=NOT_COMPLETED_ENDS`: the runs that did not complete."""
    @staticmethod
    def open_workflow_runs(
        *, workflow: AnyWorkflow | str | None = None, states: frozenset[OpenWorkflowRunState] = ...,
        before: datetime | None = None,
    ) -> RunFilter:
        """The workflow runs that did not end and are not quarantined, the newest first, child runs included."""
    @staticmethod
    def ended_workflow_runs(
        *, children: ChildRuns, workflow: AnyWorkflow | str | None = None, ends: frozenset[RunEndKind] = ...,
        before: datetime | None = None,
    ) -> RunFilter:
        """The workflow runs that ended, the last end first. `ends=NOT_COMPLETED_ENDS`: the runs that did not
        complete."""
    @staticmethod
    def quarantined_workflow_runs(
        *, workflow: AnyWorkflow | str | None = None, reasons: frozenset[QuarantineReason] = ...,
        before: datetime | None = None,
    ) -> RunFilter:
        """The quarantined workflow runs, also the ones that were paused or ending, child runs included."""
    @staticmethod
    def children_of(run: AnyWorkflowRunRef) -> RunFilter:
        """The child runs of a workflow run, in step order."""
    @staticmethod
    def steps_of(run: AnyWorkflowRunRef) -> RunFilter:
        """The task runs of the steps of a workflow run, in step order."""
    @staticmethod
    def reruns_of(run: AnyRunRef) -> RunFilter:
        """The reruns of a run, the newest first."""

type _AsgiMessage = Mapping[str, object]

class AsgiApp(Protocol):
    """Standard ASGI 3.0 callable interface (external server boundary; mount in uvicorn, Starlette, or FastAPI)."""
    async def __call__(
        self, scope: _AsgiMessage, receive: Callable[[], Awaitable[_AsgiMessage]],
        send: Callable[[_AsgiMessage], Awaitable[None]],
    ) -> None: ...

class WebAccessLevel(Enum):
    """What one caller of the web UI may do."""

    NO_ACCESS = 'NO_ACCESS'
    """The answer is 403, and it tells nothing about the database."""
    VIEW = 'VIEW'
    """The caller reads the runs and their values, and gives no command."""
    VIEW_AND_COMMAND = 'VIEW_AND_COMMAND'
    """The caller also gives commands, when the web UI was made with `allow_commands=True`."""

@final
@dataclass(frozen=True)
class AccessRuleFailed:
    """The rule of `WebAccess.checked_by` could not decide, for example because a session store is down. The caller gets
    503 `ACCESS_RULE_FAILED`. The log gets `cause` once, and the caller never."""

    cause: str

@final
@dataclass(frozen=True)
class WebAccessRequest:
    """One request of the web UI, for the rule of `WebAccess.checked_by`. `path` is the path below the mount, such as
    `/api/tasks`, percent-encoded and with no query. `headers` has each name in lower case; the values of a name that the
    request gives more than once are joined."""

    method: str
    path: str
    headers: Mapping[str, str]

@final
class WebAccess:
    """Who reaches the web UI: `WebAccess.checked_by(rule)` or `WebAccess.open_to_every_caller(hosts=[...])`. The page
    itself holds no fact of a run, so each caller gets it; the rule decides about every read and every command."""

    @staticmethod
    def checked_by(rule: Callable[[WebAccessRequest], Awaitable[Ok[WebAccessLevel] | Err[AccessRuleFailed]]]) -> WebAccess:
        """`rule` answers for each read and each command: `Ok(level)`, or `Err(AccessRuleFailed(cause))` when it cannot
        decide. The caller of a failed rule gets 503 and no fact of a run. An error that the rule raises is a defect: it goes
        to the server, and the caller gets nothing. A rule that gives `VIEW` must read a credential that another site cannot send (a cookie, a token); a rule that reads none must check
        `headers['host']`, as `open_to_every_caller` does."""

    @staticmethod
    def open_to_every_caller(*, hosts: Sequence[str]) -> WebAccess:
        """Each caller that reaches the server reads every run, and gives commands with `allow_commands=True`: for a
        server that checks its callers itself, or that only trusted callers reach. `hosts`: the names under which the
        page is served, such as `localhost`, with no port; a request to another host gets 421."""

@final
@dataclass(frozen=True)
class ReplayQuarantineGroup:
    """Live runs of one workflow version that would quarantine at the same first difference (`runs` samples up to 100 ids; `total` counts all)."""
    workflow_name: str
    workflow_version: int
    first_difference: str
    runs: tuple[WorkflowRunId, ...]
    total: int

class ReplayCouldNotTestReason(Enum):
    """Why a live run could not be replayed."""
    NO_BODY_IN_THIS_BUILD = "NO_BODY_IN_THIS_BUILD"
    """This build has no code for the run's workflow version."""
    READ_FAILED = "READ_FAILED"
    """Reading the run's recorded steps failed."""
    RUN_ENDED_DURING_TEST = "RUN_ENDED_DURING_TEST"
    """The run ended while the replay ran."""
    BODY_NEW_SEGMENT_REFUSED = "BODY_NEW_SEGMENT_REFUSED"
    """The body called `new_segment` and the call was refused during the replay (open steps remain, or the carried value is too large or does not encode)."""
    BODY_WORKFLOW_FAILED = "BODY_WORKFLOW_FAILED"
    """The body returned a declared workflow failure during the replay."""
    BODY_CALL_INVALID = "BODY_CALL_INVALID"
    """The body called a context method with an argument that the call refuses."""
    BODY_CALL_DEFERRED = "BODY_CALL_DEFERRED"
    """The body made a recorded call that the next wake-up makes again."""
    RECORD_UNREADABLE = "RECORD_UNREADABLE"
    """A recorded step of the run could not be decoded."""

@final
@dataclass(frozen=True)
class NoStepReached:
    """(`ReplayCouldNotTestGroup.step`) The replay stopped before it reached any step."""

@final
@dataclass(frozen=True)
class ReplayCouldNotTestGroup:
    """Live runs of one workflow version that stopped at the same 1-based `step` (or `NoStepReached`) for the same `reason` (`runs` samples up to 100 ids; `total` counts all)."""
    workflow_name: str
    workflow_version: int
    step: int | NoStepReached
    reason: ReplayCouldNotTestReason
    runs: tuple[WorkflowRunId, ...]
    total: int

@final
@dataclass(frozen=True)
class ReplayReport:
    """`tested` live runs were replayed; `not_tested` exceeded `max_runs`; `could_not_test` lists runs that were within `max_runs` but could not be replayed (a run counted there is in neither `tested` nor `not_tested`). The outcome of `replay_test` says which case holds."""
    # Three facts have three outcome names: ReplayClean, ReplayFoundProblems and ReplayIncomplete.
    tested: int
    not_tested: int
    could_not_test: tuple[ReplayCouldNotTestGroup, ...]

@final
@dataclass(frozen=True)
class ShortSample:
    """A sample of stored values that the live check could not fill: it stopped the read of the table at its time bound,
    before the oldest row. It judged the newest values only.

    `values_of` names a task, a workflow version, a step, or the value codec. `judged` of `wanted` values were judged,
    after `rows_read` rows of the table."""
    values_of: str
    judged: int
    wanted: int
    rows_read: int

class WorkerStopCause(Enum):
    STOP_SIGNAL = "STOP_SIGNAL"
    DRAIN_REQUEST = "DRAIN_REQUEST"

@final
@dataclass(frozen=True)
class WorkerStopped:
    cause: WorkerStopCause
    stopped_at: datetime

@final
@dataclass(frozen=True)
class NeverConnected:
    """The app made no call that needs the database, so there was no connection to close."""

@final
@dataclass(frozen=True)
class AlreadyClosed:
    """The app was closed before."""

@final
@dataclass(frozen=True)
class Closed:
    """The connections are closed. Every call in flight that writes ended before."""

@final
@dataclass(frozen=True)
class ClosedWithWritesUnfinished:
    """The connections are closed, and `unfinished` calls that write did not end within 5 seconds. Nobody knows whether they
    committed: read the state of their runs before you make them again. The app logs this as a warning."""
    unfinished: int

type CloseOutcome = NeverConnected | AlreadyClosed | Closed | ClosedWithWritesUnfinished
"""What `app.close()` found. A close that comes while another one runs waits for the end of that one and gives the same answer."""


@final
class AsyncSchedules:
    """Schedules at run time. A schedule is owned by code (`Definitions.schedules`) or made here (owned by data).
    `pause` and `resume` work for both; `change` and `remove` only for a data schedule. A write has no key: after a
    lost reply `retry` is `SAME_CALL_READS_THE_STATE`, and `app.repeat` does not take it. Each write
    sets a state, so the same call again is safe (see `MaybeScheduleCreated`, `MaybeApplied` and `MaybeFired`)."""
    @overload
    async def create[In, T, E](
        self, name: str, target: Task[In, T, E], input: In, *, pattern: SchedulePattern, timezone: ZoneInfo,
        catch_up: int, reason: str, retention: Retention | None = None, priority: int | None = None,
        start_within: timedelta | None = None,
    ) -> ScheduleCreateOutcome: ...
    @overload
    async def create[In, T, E](
        self, name: str, target: DurableFunction[In, T, E], input: In, *, pattern: SchedulePattern,
        timezone: ZoneInfo, catch_up: int, reason: str, retention: Retention | None = None,
    ) -> ScheduleCreateOutcome: ...
    @overload
    async def create[In, T](
        self, name: str, target: Graph[In, T], input: In, *, pattern: SchedulePattern, timezone: ZoneInfo,
        catch_up: int, reason: str, retention: Retention | None = None,
    ) -> ScheduleCreateOutcome: ...
    @overload
    async def change[In, T, E](
        self, name: str, target: Task[In, T, E], input: In, *, pattern: SchedulePattern, timezone: ZoneInfo,
        catch_up: int, reason: str, retention: Retention | None = None, priority: int | None = None,
        start_within: timedelta | None = None,
    ) -> ScheduleChangeOutcome: ...
    @overload
    async def change[In, T, E](
        self, name: str, target: DurableFunction[In, T, E], input: In, *, pattern: SchedulePattern,
        timezone: ZoneInfo, catch_up: int, reason: str, retention: Retention | None = None,
    ) -> ScheduleChangeOutcome: ...
    @overload
    async def change[In, T](
        self, name: str, target: Graph[In, T], input: In, *, pattern: SchedulePattern, timezone: ZoneInfo,
        catch_up: int, reason: str, retention: Retention | None = None,
    ) -> ScheduleChangeOutcome: ...
    async def remove(self, name: str, *, reason: str) -> ScheduleRemoveOutcome: ...
    async def pause(self, name: str, *, reason: str) -> SchedulePauseOutcome: ...
    async def resume(self, name: str, *, reason: str) -> SchedulePauseOutcome:
        """Resumes a paused schedule. The fire times that passed during the pause follow the schedule's `catch_up`:
        the newest `catch_up` of them fire once each (oldest first); the older ones are skipped and counted. Later
        fire times follow the pattern."""
    async def fire(self, name: str, *, fire_time: datetime, reason: str) -> ScheduleFireOutcome:
        """Fires one fire time by hand; a fire time that fired already gives `AlreadyFired`."""
    async def state(self, name: str) -> ScheduleReadOutcome: ...
    async def fires(
        self, name: str, *, page_size: int, after: PageCursor | None = None, from_at: datetime | None = None,
        to_at: datetime | None = None,
    ) -> ScheduleFiresReadOutcome:
        """The fire history (`page_size` 1 to 1,000; an optional UTC window `[from_at, to_at]`)."""

@final
class AsyncQueues:
    async def state(self, name: str) -> QueueReadOutcome: ...
    async def pause(self, name: str, *, reason: str) -> QueueCommandOutcome:
        """Stops new claims from the queue; running attempts go on."""
    async def resume(self, name: str, *, reason: str) -> QueueCommandOutcome: ...

@final
class AsyncTasks:
    """Where the attempts of a task run. A task that crashes shared child processes is found by the engine and runs alone."""
    async def state(self, name: str) -> TaskStateReadOutcome:
        """`SharesProcess`, `OnTest` or `RunsAlone`."""
    async def run_alone(self, name: str, *, reason: str) -> TaskCommandOutcome:
        """Every new attempt of the task runs alone in an isolated child process, until `share_again`. Attempts that run now go
        on where they are."""
    async def share_again(self, name: str, *, reason: str) -> TaskCommandOutcome:
        """The attempts of the task share a process again, and nothing is known against it. For use after a repair."""

@final
class AsyncLimits:
    async def set_max_open(self, name: str, *, max_open: int, reason: str) -> LimitSetMaxOpenOutcome:
        """Sets the live bound of a run limit (1 to 10,000; `initial_max_open` only seeds it)."""
    async def state(self, name: str) -> LimitReadOutcome: ...
    async def list_runs(
        self, name: str, *, role: Literal[LimitPlace.HOLDS_PLACE, LimitPlace.WAITS_FOR_PLACE] | None = None,
        key: str | int | TaskRunId | WorkflowRunId | CreatedByNoRun | None = None, page_size: int,
        after: PageCursor | None = None,
    ) -> LimitRunsReadOutcome:
        """The runs under a limit (`role` none: both). `key`: a text or an int is the value of the key field of a
        `per_key` limit; a creating run id or `CreatedByNoRun.NO_RUN` selects runs of a `per_creating_run` limit."""

@final
class AsyncFeed:
    """The sequenced event feed. A registered reader keeps its unread events for up to `max_lag`."""
    async def register(
        self, name: str, *, start: FeedStart | FeedPosition, max_lag: timedelta
    ) -> FeedRegisterOutcome:
        """`max_lag` >= 1 minute, no maximum. A `FeedPosition` start is exclusive: the first event that the
        reader gets is the one after it."""
    async def unregister(self, name: str) -> FeedUnregisterOutcome: ...
    async def acknowledge_and_read(
        self, name: str, *, acknowledge_to: FeedPosition, max_wait: timedelta
    ) -> FeedReadOutcome:
        """Acknowledges the events up to `acknowledge_to`, then gives at most 1,000 events after it, in feed order.
        Retention may drop every event up to `acknowledge_to`: pass only the position of the last event that you
        processed. Every event has its own position, so a reader that saves one and crashes resumes at the next."""
    async def current_position(self) -> FeedPositionOutcome: ...

@final
class AsyncOps:
    """Operator, deployment and monitoring calls."""
    async def list_runs(self, filter: RunFilter, *, page_size: int, after: PageCursor | None = None) -> ListRunsOutcome:
        """Runs that match `filter` (`page_size` 1 to 1,000)."""
    async def health(self) -> HealthOutcome: ...
    async def drain_worker(self, worker: WorkerId, *, reason: str) -> WorkerDrainOutcome:
        """Asks `worker` to drain: no new claims, running work finishes."""
    async def registered_workflow(self, name: str, *, version: int | None = None) -> RegisteredWorkflowOutcome: ...
    async def database_time(self) -> DatabaseTimeOutcome: ...
    async def check_live(self) -> LiveCheckOutcome: ...
    async def install_outbox(self, database: str) -> OutboxInstallOutcome:
        """Installs the outbox table and its queue index in the separate app database `database` (idempotent; one
        transaction). The schema must exist. `OutboxInstalled` means this call created the table; `OutboxAlreadyCurrent`
        means the table and index were already those of this build; `OutboxNotInstalled(reason)` means the database is
        unchanged."""
    async def replay_test(self, *, max_runs: int) -> ReplayTestOutcome:
        """Replays the open durable-function runs on this build with no side effects (`max_runs` 1 to 1,000,000)."""
    def on_notice(self, handler: Callable[[FeedEvent], None]) -> None:
        """Registers a best-effort handler for the events that this worker writes (use `feed` for durable delivery). The
        handler runs in a child process of the worker, not in the program that called `serve()`. At most 32 handlers; a
        call with no `Worker`, after `serve()`, or past the 32nd handler is a `PerennialDefect`."""
    def web_ui(
        self, *, access: WebAccess, allow_commands: bool, trace_link: TraceLink | None = None, style_sheet_url: str | None = None,
    ) -> AsgiApp:
        """The monitoring web UI as an ASGI app. `access` says who reaches it. `allow_commands=False`: read only, whatever
        `access` grants. `trace_link` links the trace id in a
        task detail (`TraceLink.parse(text)`). The page adds the style sheet at `style_sheet_url` after its own."""

# --- The apps

class AsyncNoWaitApp:
    """The calls that do not wait for another run: `attempt.app` is this app (a body must not hold a seat to wait).
    `AsyncPerennial` has every one of them and adds waits, reruns, transactions and the sub-surfaces. The app
    repeats a lost write within its `give_up_after`. A call of `attempt.app` is one try, and it commits only
    while the attempt holds its claim: after that it gives `AttemptLostClaim`, and nothing was written."""
    async def send[In, T, E](
        self, task: Task[In, T, E], input: In, *, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> NoWaitSendOutcome[TaskRunRef[In, T, E]]:
        """A lost reply gives `MaybeSent` with `retry` `ONLY_AS_REPEAT`: only `app.repeat(maybe)` repairs it."""
    async def send_keyed[In, T, E](
        self, task: Task[In, T, E], input: In, *, key: Once, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> NoWaitKeyedSendOutcome[TaskRunRef[In, T, E]]:
        """A lost reply gives `MaybeSent` with `retry` `SAME_CALL_AGAIN`: the same call again is safe."""
    async def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> NoWaitBatchSendOutcome[TaskRunRef[In, T, E]]:
        """Sends 1 to 1,000 unkeyed items in one transaction."""
    async def send_batch_keyed[In, T, E](
        self, task: Task[In, T, E], items: Sequence[KeyedSendItem[In]]
    ) -> NoWaitKeyedBatchSendOutcome[TaskRunRef[In, T, E]]:
        """Sends 1 to 1,000 keyed items in one transaction."""
    @overload
    async def start[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> NoWaitStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start[In, T](
        self, workflow: Graph[In, T], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> NoWaitStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> NoWaitKeyedStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_keyed[In, T](
        self, workflow: Graph[In, T], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> NoWaitKeyedStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[StartItem[In]],
    ) -> NoWaitBatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch[In, T](
        self, workflow: Graph[In, T], items: Sequence[StartItem[In]]
    ) -> NoWaitBatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[KeyedStartItem[In]],
    ) -> NoWaitKeyedBatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch_keyed[In, T](
        self, workflow: Graph[In, T], items: Sequence[KeyedStartItem[In]]
    ) -> NoWaitKeyedBatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, run: AnyWorkflowRunRef, payload: Signal[Never], *, match_key: str | None = None, dedup_key: None = None,
    ) -> NoWaitSignalOutcome[SignalSent]:
        """With no dedup key, a lost reply gives `MaybeSignaled` with `retry` `ONLY_AS_REPEAT`."""
    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, run: AnyWorkflowRunRef, payload: Signal[Never], *, match_key: str | None = None, dedup_key: str,
    ) -> NoWaitDedupSignalOutcome[SignalSent]:
        """With a dedup key, a lost reply gives `MaybeSignaled` with `retry` `SAME_CALL_AGAIN`."""
    @overload
    async def signal[R](
        self, run: AnyDurableRunRef, payload: Signal[R], *, match_key: str | None = None, dedup_key: None = None,
    ) -> NoWaitSignalOutcome[SignalAwaitingReply[R]]:
        """A signal with a reply type goes only to a durable-function run."""
    @overload
    async def signal[R](
        self, run: AnyDurableRunRef, payload: Signal[R], *, match_key: str | None = None, dedup_key: str,
    ) -> NoWaitDedupSignalOutcome[SignalAwaitingReply[R]]: ...
    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[Never], *, key: Once,
        match_key: str | None = None, dedup_key: None = None,
    ) -> NoWaitSignalOrStartOutcome[DurableRunRef[In, T, E], SignalSent]:
        """Signals the open run of `key`, or starts a new run with `key` and the signal when `key` names no run, in one
        step. With no dedup key, a lost reply gives `MaybeSignaledOrStarted` with `retry` `ONLY_AS_REPEAT`."""
    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[Never], *, key: Once,
        match_key: str | None = None, dedup_key: str,
    ) -> NoWaitDedupSignalOrStartOutcome[DurableRunRef[In, T, E], SignalSent]:
        """With a dedup key, a lost reply gives `MaybeSignaledOrStarted` with `retry` `SAME_CALL_AGAIN`."""
    @overload
    async def signal_or_start[In, T](
        self, workflow: Graph[In, T], input: In, payload: Signal[Never], *, key: Once, match_key: str | None = None,
        dedup_key: None = None,
    ) -> NoWaitSignalOrStartOutcome[GraphRunRef[In, T], SignalSent]: ...
    @overload
    async def signal_or_start[In, T](
        self, workflow: Graph[In, T], input: In, payload: Signal[Never], *, key: Once, match_key: str | None = None,
        dedup_key: str,
    ) -> NoWaitDedupSignalOrStartOutcome[GraphRunRef[In, T], SignalSent]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[R], *, key: Once,
        match_key: str | None = None, dedup_key: None = None,
    ) -> NoWaitSignalOrStartOutcome[DurableRunRef[In, T, E], SignalAwaitingReply[R]]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[R], *, key: Once,
        match_key: str | None = None, dedup_key: str,
    ) -> NoWaitDedupSignalOrStartOutcome[DurableRunRef[In, T, E], SignalAwaitingReply[R]]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeSent[R, LostReplyOnlyAsRepeat]
    ) -> NoWaitRepeatSendOutcome[R]:
        """Repairs a lost write that had no key, with the same run id: the first call if it committed, else the same
        request now. A lost write with a key is repaired by the same call again too, and its repeat can name the run
        of an equal call."""
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedSent[R, LostReplyCallAgain]
    ) -> NoWaitRepeatKeyedSendOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeBatchSent[R, LostReplyOnlyAsRepeat]
    ) -> NoWaitRepeatBatchSendOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedBatchSent[R, LostReplyCallAgain]
    ) -> NoWaitRepeatKeyedBatchSendOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeStarted[R, LostReplyOnlyAsRepeat]
    ) -> NoWaitRepeatStartOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedStarted[R, LostReplyCallAgain]
    ) -> NoWaitRepeatKeyedStartOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeBatchStarted[R, LostReplyOnlyAsRepeat]
    ) -> NoWaitRepeatBatchStartOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedBatchStarted[R, LostReplyCallAgain]
    ) -> NoWaitRepeatKeyedBatchStartOutcome[R]: ...
    @overload
    async def repeat[S](
        self, maybe: MaybeSignaled[S, LostReplyOnlyAsRepeat]
    ) -> NoWaitRepeatSignalOutcome[S]: ...
    @overload
    async def repeat[S](
        self, maybe: MaybeKeyedSignaled[S, LostReplyCallAgain]
    ) -> NoWaitRepeatKeyedSignalOutcome[S]: ...
    @overload
    async def repeat[R, S](
        self, maybe: MaybeSignaledOrStarted[R, S, LostReplyOnlyAsRepeat]
    ) -> NoWaitRepeatSignalOrStartOutcome[R, S]: ...
    @overload
    async def state(self, run: AnyTaskRunRef) -> StateReadOutcome[TaskRunFacts]: ...
    @overload
    async def state(self, run: AnyWorkflowRunRef) -> StateReadOutcome[WorkflowRunFacts]: ...
    async def published[V](self, run: AnyRunRef, published: PublishedValue[V]) -> PublishedReadOutcome[V]:
        """The latest value published under this name."""
    async def workflow_run(self, id: WorkflowRunId) -> WorkflowRunReadOutcome:
        """The ref of a workflow run from its id alone (a log line, an event), of the form that the run has: a
        `DurableRunRef` or a `GraphRunRef`, values left encoded. `match` it to make a call of one form."""
        # A workflow run has two ref types, one per form, so a read by id finds the form.
    @overload
    async def cancel(
        self, run: AnyTaskRunRef, *, scope: CancelScope, reason: str
    ) -> NoWaitTaskCancelOutcome: ...
    @overload
    async def cancel(
        self, run: AnyWorkflowRunRef, *, running_steps: RunningSteps, reason: str,
    ) -> NoWaitWorkflowCommandOutcome: ...
    async def pause(
        self, run: AnyWorkflowRunRef, *, reason: str
    ) -> NoWaitWorkflowCommandOutcome: ...
    async def resume(
        self, run: AnyWorkflowRunRef, *, reason: str
    ) -> NoWaitWorkflowCommandOutcome: ...
    async def unblock(
        self, run: AnyWorkflowRunRef, *, quarantine: QuarantineId, reason: str
    ) -> NoWaitUnblockOutcome: ...
    async def fail(
        self, run: AnyWorkflowRunRef, *, running_steps: RunningSteps, reason: str,
    ) -> NoWaitWorkflowCommandOutcome: ...
    async def request_end(
        self, run: AnyDurableRunRef, *, window: timedelta, reason: str
    ) -> NoWaitRequestEndOutcome: ...
    async def move_to_version(
        self, run: AnyDurableRunRef, *, version: int, reason: str
    ) -> NoWaitVersionMoveOutcome: ...

@final
class AsyncPerennial(AsyncNoWaitApp):
    """The async Perennial client. `close()` closes its connections; `async with app:` closes them at the end of the
    block."""
    @staticmethod
    def create(
        definitions: Definitions, *, database: Database, worker: Worker | None = None,
        scheduler: Scheduler | None = None, app_databases: tuple[AppDatabase, ...] = (), telemetry: Telemetry = ...,
        value_codec: ValueCodec | None = None, refuse_sends_and_starts: bool = False, give_up_after: timedelta = ...,
    ) -> Ok[AsyncPerennial] | Err[InvalidConfig]:
        """Checks the configuration and the definitions. It reads the source files that declare the
        definitions, and no database (the settings are parsed).
        `give_up_after`: 5 s by default; zero is one try, with no repeat. `refuse_sends_and_starts=True` refuses every
        call that makes a run
        (`SENDS_AND_STARTS_TURNED_OFF`), for a rolling deploy."""
    async def __aenter__(self) -> Self: ...
    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None: ...
    def with_give_up_after(self, give_up_after: timedelta) -> AsyncPerennial:
        """The same app with another `give_up_after`: how long its calls repeat a lost or failed database call (zero is one
        try). It does not limit the whole call. A try that has started is not cut, and each of its steps can take 30
        seconds, or `acquire_timeout` when that is longer, for its wait for a connection and its statements together, and
        then 10 seconds for the cancel of a statement.

        It shares the connections: `close()` on either closes both. A call in a caller's transaction is not repeated, so the
        bound does not change it.

        Two bounds are defects (`PerennialDefect`), as the call has no refusal for them: a negative bound, and a bound above
        18446744073709551615 microseconds. A `timedelta` holds no part below a microsecond."""
        ...
    async def close(self) -> CloseOutcome:
        """Closes the connections of the app. It waits up to 5 seconds for the calls in flight that write. A call made
        after it is a defect, and a call that is still in flight then can be one. A worker of the app that still drains
        has connections of its own: the calls of its running attempts go on. A write that did not end within the 5 seconds has an unknown outcome: the answer counts it."""
        # close is a model call in all three languages; `async with` stays.
    @property
    def schedules(self) -> AsyncSchedules: ...
    @property
    def queues(self) -> AsyncQueues: ...
    @property
    def tasks(self) -> AsyncTasks: ...
    @property
    def limits(self) -> AsyncLimits: ...
    @property
    def feed(self) -> AsyncFeed: ...
    @property
    def ops(self) -> AsyncOps: ...
    async def send[In, T, E](
        self, task: Task[In, T, E], input: In, *, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> SendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_keyed[In, T, E](
        self, task: Task[In, T, E], input: In, *, key: Once, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> KeyedSendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> BatchSendOutcome[TaskRunRef[In, T, E]]: ...
    async def send_batch_keyed[In, T, E](
        self, task: Task[In, T, E], items: Sequence[KeyedSendItem[In]]
    ) -> KeyedBatchSendOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def start[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> StartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start[In, T](
        self, workflow: Graph[In, T], input: In, *, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> StartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> KeyedStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_keyed[In, T](
        self, workflow: Graph[In, T], input: In, *, key: Once, deadline: timedelta = ...,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> KeyedStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[StartItem[In]],
    ) -> BatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch[In, T](
        self, workflow: Graph[In, T], items: Sequence[StartItem[In]]
    ) -> BatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_batch_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], items: Sequence[KeyedStartItem[In]],
    ) -> KeyedBatchStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_batch_keyed[In, T](
        self, workflow: Graph[In, T], items: Sequence[KeyedStartItem[In]]
    ) -> KeyedBatchStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, run: AnyWorkflowRunRef, payload: Signal[Never], *, match_key: str | None = None, dedup_key: None = None,
    ) -> SignalOutcome[SignalSent]: ...
    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, run: AnyWorkflowRunRef, payload: Signal[Never], *, match_key: str | None = None, dedup_key: str,
    ) -> DedupSignalOutcome[SignalSent]: ...
    @overload
    async def signal[R](
        self, run: AnyDurableRunRef, payload: Signal[R], *, match_key: str | None = None, dedup_key: None = None,
    ) -> SignalOutcome[SignalAwaitingReply[R]]: ...
    @overload
    async def signal[R](
        self, run: AnyDurableRunRef, payload: Signal[R], *, match_key: str | None = None, dedup_key: str,
    ) -> DedupSignalOutcome[SignalAwaitingReply[R]]: ...
    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[Never], *, key: Once,
        match_key: str | None = None, dedup_key: None = None,
    ) -> SignalOrStartOutcome[DurableRunRef[In, T, E], SignalSent]:
        """Signals the open run of `key`, or starts a new run with `key` and the signal when `key` names no run, in one
        step. With no dedup key, a lost reply gives `MaybeSignaledOrStarted` with `retry` `ONLY_AS_REPEAT`."""
    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[Never], *, key: Once,
        match_key: str | None = None, dedup_key: str,
    ) -> DedupSignalOrStartOutcome[DurableRunRef[In, T, E], SignalSent]:
        """With a dedup key, a lost reply gives `MaybeSignaledOrStarted` with `retry` `SAME_CALL_AGAIN`."""
    @overload
    async def signal_or_start[In, T](
        self, workflow: Graph[In, T], input: In, payload: Signal[Never], *, key: Once, match_key: str | None = None,
        dedup_key: None = None,
    ) -> SignalOrStartOutcome[GraphRunRef[In, T], SignalSent]: ...
    @overload
    async def signal_or_start[In, T](
        self, workflow: Graph[In, T], input: In, payload: Signal[Never], *, key: Once, match_key: str | None = None,
        dedup_key: str,
    ) -> DedupSignalOrStartOutcome[GraphRunRef[In, T], SignalSent]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[R], *, key: Once,
        match_key: str | None = None, dedup_key: None = None,
    ) -> SignalOrStartOutcome[DurableRunRef[In, T, E], SignalAwaitingReply[R]]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[R], *, key: Once,
        match_key: str | None = None, dedup_key: str,
    ) -> DedupSignalOrStartOutcome[DurableRunRef[In, T, E], SignalAwaitingReply[R]]: ...
    @overload
    async def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> TaskRerunOutcome[TaskRunRef[In, T, E]]:
        """A new run from a failed, cancelled or deadline-passed run (`Origin`: `RerunOf`; `reason` 1 to 1,024
        bytes). A rerun of a task run has the queue, the priority of that queue, the attempts and the run limit
        that the task has now. A rerun of a workflow run keeps the version and the run limit of its source."""
    @overload
    async def rerun[In, T, E](
        self, source: DurableRunRef[In, T, E], *, reason: str
    ) -> WorkflowRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def rerun[In, T](
        self, source: GraphRunRef[In, T], *, reason: str
    ) -> WorkflowRerunOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> KeyedTaskRerunOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: DurableRunRef[In, T, E], *, reason: str, key: Once
    ) -> KeyedWorkflowRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def rerun_keyed[In, T](
        self, source: GraphRunRef[In, T], *, reason: str, key: Once
    ) -> KeyedWorkflowRerunOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeSent[R, LostReplyOnlyAsRepeat]
    ) -> RepeatSendOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedSent[R, LostReplyCallAgain]
    ) -> RepeatKeyedSendOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeBatchSent[R, LostReplyOnlyAsRepeat]
    ) -> RepeatBatchSendOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedBatchSent[R, LostReplyCallAgain]
    ) -> RepeatKeyedBatchSendOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeStarted[R, LostReplyOnlyAsRepeat]
    ) -> RepeatStartOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedStarted[R, LostReplyCallAgain]
    ) -> RepeatKeyedStartOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeBatchStarted[R, LostReplyOnlyAsRepeat]
    ) -> RepeatBatchStartOutcome[R]: ...
    @overload
    async def repeat[R](
        self, maybe: MaybeKeyedBatchStarted[R, LostReplyCallAgain]
    ) -> RepeatKeyedBatchStartOutcome[R]: ...
    @overload
    async def repeat[S](
        self, maybe: MaybeSignaled[S, LostReplyOnlyAsRepeat]
    ) -> RepeatSignalOutcome[S]: ...
    @overload
    async def repeat[S](
        self, maybe: MaybeKeyedSignaled[S, LostReplyCallAgain]
    ) -> RepeatKeyedSignalOutcome[S]: ...
    @overload
    async def repeat[R, S](
        self, maybe: MaybeSignaledOrStarted[R, S, LostReplyOnlyAsRepeat]
    ) -> RepeatSignalOrStartOutcome[R, S]: ...
    @overload
    async def repeat[In, T, E](
        self, maybe: MaybeRerun[TaskRunRef[In, T, E], LostReplyOnlyAsRepeat]
    ) -> RepeatTaskRerunOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def repeat[In, T, E](
        self, maybe: MaybeKeyedRerun[TaskRunRef[In, T, E], LostReplyCallAgain]
    ) -> RepeatKeyedTaskRerunOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def repeat[In, T, E](
        self, maybe: MaybeRerun[DurableRunRef[In, T, E], LostReplyOnlyAsRepeat],
    ) -> RepeatWorkflowRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def repeat[In, T, E](
        self, maybe: MaybeKeyedRerun[DurableRunRef[In, T, E], LostReplyCallAgain],
    ) -> RepeatKeyedWorkflowRerunOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def repeat[In, T](
        self, maybe: MaybeRerun[GraphRunRef[In, T], LostReplyOnlyAsRepeat]
    ) -> RepeatWorkflowRerunOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def repeat[In, T](
        self, maybe: MaybeKeyedRerun[GraphRunRef[In, T], LostReplyCallAgain]
    ) -> RepeatKeyedWorkflowRerunOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def run_for_key[In, T, E](self, definition: Task[In, T, E], key: str) -> RunForKeyOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def run_for_key[In, T, E](
        self, definition: DurableFunction[In, T, E], key: str
    ) -> RunForKeyOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def run_for_key[In, T](self, definition: Graph[In, T], key: str) -> RunForKeyOutcome[GraphRunRef[In, T]]: ...
    @overload
    def transaction[C: AsyncDbConnection](self, connection: C, *, database: None = None) -> AsyncCallerTransaction[C]:
        """Wraps `connection`, which holds an open transaction on the Perennial database. No I/O."""
    @overload
    def transaction[C: AsyncDbConnection](self, connection: C, *, database: str) -> AsyncOutboxTransaction[C]:
        """Wraps `connection`, which holds an open transaction on the app database `database`. No I/O."""
    @overload
    async def held_answer[R](self, call: HeldSend[R]) -> HeldAnswerOutcome[HeldSendAnswer[R]]:
        """The answer of a held call after the commit, or where it is now (not committed yet, not applied yet,
        rolled back). One overload per held verb: the answer is that verb's own."""
    @overload
    async def held_answer[R](self, call: HeldKeyedSend[R]) -> HeldAnswerOutcome[HeldKeyedSendAnswer[R]]: ...
    @overload
    async def held_answer[R](self, call: HeldBatchSend[R]) -> HeldAnswerOutcome[HeldBatchSendAnswer[R]]: ...
    @overload
    async def held_answer[R](self, call: HeldKeyedBatchSend[R]) -> HeldAnswerOutcome[HeldKeyedBatchSendAnswer[R]]: ...
    @overload
    async def held_answer[R](self, call: HeldStart[R]) -> HeldAnswerOutcome[HeldStartAnswer[R]]: ...
    @overload
    async def held_answer[R](self, call: HeldKeyedStart[R]) -> HeldAnswerOutcome[HeldKeyedStartAnswer[R]]: ...
    @overload
    async def held_answer[R](self, call: HeldBatchStart[R]) -> HeldAnswerOutcome[HeldBatchStartAnswer[R]]: ...
    @overload
    async def held_answer[R](self, call: HeldKeyedBatchStart[R]) -> HeldAnswerOutcome[HeldKeyedBatchStartAnswer[R]]: ...
    @overload
    async def held_answer[S](self, call: HeldSignal[S]) -> HeldAnswerOutcome[HeldSignalAnswer[S]]: ...
    @overload
    async def held_answer[R, S](self, call: HeldSignalOrStart[R, S]) -> HeldAnswerOutcome[HeldSignalOrStartAnswer[R, S]]: ...
    @overload
    async def held_answer[R](self, call: HeldRerun[R]) -> HeldAnswerOutcome[HeldRerunAnswer[R]]: ...
    @overload
    async def held_answer[R](self, call: HeldKeyedRerun[R]) -> HeldAnswerOutcome[HeldKeyedRerunAnswer[R]]: ...
    # Waits: `max_wait` 0 or more, no maximum; 0 reads the current answer once (`StillOpen`, `NoChangeYet`, ...
    # while the run is open); a pause never ends a wait.
    # zero is a length, not a sentinel; durable waits keep "above 0".
    @overload
    async def wait[In, T, E](self, run: TaskRunRef[In, T, E], *, max_wait: timedelta) -> TaskWaitOutcome[T, E]: ...
    @overload
    async def wait[In, T, E](self, run: DurableRunRef[In, T, E], *, max_wait: timedelta) -> DurableWaitOutcome[T, E]: ...
    @overload
    async def wait[In, T](self, run: GraphRunRef[In, T], *, max_wait: timedelta) -> GraphWaitOutcome[T]: ...
    @overload
    async def wait_change(
        self, run: AnyWorkflowRunRef, *, after: None = None, max_wait: timedelta
    ) -> ChangeWaitOutcome:
        """With no `after`: the current state at once. A task run has no state wait: wait for its end."""
    @overload
    async def wait_change(
        self, run: AnyWorkflowRunRef, *, after: ChangeToken, max_wait: timedelta
    ) -> TokenChangeWaitOutcome:
        """Waits for a state newer than `after`."""
    @overload
    async def wait_published[V](
        self, run: AnyTaskRunRef, published: PublishedValue[V], *, after: None = None, max_wait: timedelta
    ) -> PublishedWaitOutcome[V, TaskRunStateCode]: ...
    @overload
    async def wait_published[V](
        self, run: AnyTaskRunRef, published: PublishedValue[V], *, after: ChangeToken, max_wait: timedelta
    ) -> TokenPublishedWaitOutcome[V, TaskRunStateCode]: ...
    @overload
    async def wait_published[V](
        self, run: AnyWorkflowRunRef, published: PublishedValue[V], *, after: None = None, max_wait: timedelta
    ) -> PublishedWaitOutcome[V, WorkflowRunStateCode]: ...
    @overload
    async def wait_published[V](
        self, run: AnyWorkflowRunRef, published: PublishedValue[V], *, after: ChangeToken, max_wait: timedelta
    ) -> TokenPublishedWaitOutcome[V, WorkflowRunStateCode]: ...
    async def wait_reply[R](self, sent: SignalAwaitingReply[R], *, max_wait: timedelta) -> ReplyWaitOutcome[R]:
        """Waits for the reply of the run to `sent`."""
    async def wait_output(
        self, run: AnyTaskRunRef, *, after: OutputPosition | None = None, max_wait: timedelta
    ) -> OutputWaitOutcome:
        """Output chunks after `after` (none: chunk 1 of the newest attempt). Chunk numbers start at 1 in every attempt;
        a position of an earlier attempt starts the newest attempt at chunk 1."""
    # Reads
    @overload
    async def input[In](self, run: TaskRunRef[In, object, object]) -> InputReadOutcome[In]: ...
    @overload
    async def input[In](self, run: DurableRunRef[In, object, object]) -> InputReadOutcome[In]: ...
    @overload
    async def input[In](self, run: GraphRunRef[In, object]) -> InputReadOutcome[In]: ...
    async def attempts(self, run: AnyTaskRunRef) -> AttemptsReadOutcome:
        """The attempts of the run, in attempt order (1 to 32,767)."""
    @overload
    async def steps(
        self, run: AnyDurableRunRef, *, page_size: int, after: PageCursor | None = None
    ) -> DurableStepsReadOutcome: ...
    @overload
    async def steps(
        self, run: GraphRunRef[object, object], *, page_size: int, after: PageCursor | None = None
    ) -> GraphStepsReadOutcome: ...
    @overload
    async def step[In, T, E](
        self, run: AnyDurableRunRef, step: int, definition: Task[In, T, E] | DatabaseStepTask[In, T, E]
    ) -> DurableStepReadOutcome[StepState[T, E]]:
        """One step of a durable-function run by its 1-based number (at most 2,147,483,647)."""
    @overload
    async def step[In, T, E](
        self, run: AnyDurableRunRef, step: int, definition: DurableFunction[In, T, E]
    ) -> DurableStepReadOutcome[StepState[T, E, DurableFunctionStepReadEnd]]: ...
    @overload
    async def step[In, T](
        self, run: AnyDurableRunRef, step: int, definition: Graph[In, T]
    ) -> DurableStepReadOutcome[StepState[T, Never, GraphStepReadEnd]]: ...
    @overload
    async def step[In, T, E](
        self, run: GraphRunRef[object, object], step: str, definition: Task[In, T, E]
    ) -> GraphStepReadOutcome[StepState[T, E]]:
        """One node of a graph run by its node id."""
    @overload
    async def step[In, T, E](
        self, run: GraphRunRef[object, object], step: str, definition: DurableFunction[In, T, E]
    ) -> GraphStepReadOutcome[StepState[T, E, DurableFunctionStepReadEnd]]: ...
    @overload
    async def step[In, T](
        self, run: GraphRunRef[object, object], step: str, definition: Graph[In, T]
    ) -> GraphStepReadOutcome[StepState[T, Never, GraphStepReadEnd]]: ...
    @overload
    async def step[S: Signal[Never]](
        self, run: GraphRunRef[object, object], step: str, definition: type[S]
    ) -> GraphStepReadOutcome[StepState[S, Never, SignalWaitStepReadEnd]]:
        """One signal wait node of a graph run, by the signal that it waits for: `Completed` holds the payload."""
    @overload
    async def end_hooks(self, run: AnyWorkflowRunRef, *, step: None = None) -> EndHooksReadOutcome:
        """The runs that the end hooks of `run` started."""
    @overload
    async def end_hooks(self, run: AnyDurableRunRef, *, step: int) -> DurableStepEndHooksReadOutcome:
        """The runs that the end hooks of one step started."""
    @overload
    async def end_hooks(self, run: GraphRunRef[object, object], *, step: str) -> GraphStepEndHooksReadOutcome:
        """The runs that the end hooks of one node started."""
    async def history(
        self, run: AnyWorkflowRunRef, *, page_size: int, after: PageCursor | None = None
    ) -> HistoryReadOutcome:
        """The events of the run with their UTC times, in order (`page_size` 1 to 1,000)."""
    # Commands (`reason` 1 to 1,024 bytes, recorded in the history of the run). A lost command gives `MaybeApplied`
    # with `retry` `SAME_CALL_READS_THE_STATE`.
    @overload
    async def cancel(
        self, run: AnyTaskRunRef, *, scope: CancelScope, reason: str
    ) -> TaskCancelOutcome: ...
    @overload
    async def cancel(
        self, run: AnyWorkflowRunRef, *, running_steps: RunningSteps, reason: str,
    ) -> WorkflowCommandOutcome:
        """A cancel of a run quarantined while ending lifts the quarantine and keeps the end of the run."""
    async def pause(
        self, run: AnyWorkflowRunRef, *, reason: str
    ) -> WorkflowCommandOutcome:
        """Nothing new starts; running work finishes."""
    async def resume(
        self, run: AnyWorkflowRunRef, *, reason: str
    ) -> WorkflowCommandOutcome: ...
    async def unblock(
        self, run: AnyWorkflowRunRef, *, quarantine: QuarantineId, reason: str
    ) -> UnblockOutcome:
        """Unblocks a quarantined run after its cause is fixed; `quarantine` must be its current id."""
    async def fail(
        self, run: AnyWorkflowRunRef, *, running_steps: RunningSteps, reason: str,
    ) -> WorkflowCommandOutcome:
        """Ends the run as failed (`FAILED_BY_OPERATOR`) and cancels its open steps."""
    async def request_end(
        self, run: AnyDurableRunRef, *, window: timedelta, reason: str
    ) -> RequestEndOutcome:
        """Delivers the end request once to a durable-function run (`window` > 0, no maximum). A graph run is a type
        error: a graceful stop of a graph is `cancel(..., running_steps=LET_RUNNING_STEPS_FINISH)` with an end hook."""
    async def move_to_version(
        self, run: AnyDurableRunRef, *, version: int, reason: str
    ) -> VersionMoveOutcome:
        """The next wake-up of the run replays on `version`. A graph run is a type error."""
    async def serve(self) -> Ok[WorkerStopped] | Err[InvalidCall[ServeInvalid] | DeployError[ServeDeploy] | TransientError[ServeTransient]]:
        """Registers the definitions and runs the worker (and the scheduler) until a stop signal or a drain. With no
        `Worker`: `InvalidCall` `WORKER_CONFIG_MISSING`. A worker whose own command line no child can run again (an
        interactive interpreter, `-c`, a script from standard input, a missing script path): `InvalidCall`
        `WORKER_ENTRY_NOT_RERUNNABLE`, field `sys.orig_argv`, before any child starts. A cancelled `serve` stops the
        worker as a stop signal does, waits for its end, and then raises the cancel."""
