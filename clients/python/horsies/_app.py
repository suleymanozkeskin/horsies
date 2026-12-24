"""horsies public API, Python client: async app, configuration, caller transactions, checks, and sub-surfaces."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Awaitable, Callable, MutableMapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, Protocol, cast, final, overload
from uuid import UUID

import horsies._core as _core
from horsies._catalog import defaults as _defaults
from horsies._catalog import wire_ops as wo
from horsies._definitions import (
    AnyTask,
    AnyWorkflow,
    Cap,
    Deadline,
    Definitions,
    Once,
    Queue,
    Retention,
)
from horsies._outcomes import Err, Ok
from horsies._reasons import (
    CallName,
    CheckProblemCode as CheckProblemCode,
    HorsiesDefect,
    DeployError,
    InvalidCall,
    QuarantineReason,
    ReasonCode,
    ReasonSubject,
    _RetryAfterCallChange,
    TransientError,
)
from horsies._runs import (
    RunEndKind,
    TaskRunId,
    TaskRunStateCode,
    WorkflowRunId,
    AnyWorkflowRunRef,
    TaskRunRef,
    WorkflowRunStateCode,
)
from horsies.core.caller_tx import AsyncStepConnection as AsyncStepConnection
from horsies.core.caller_tx import DatabaseStatementFailed as DatabaseStatementFailed
from horsies.core.caller_tx import StatementAnswer as StatementAnswer
from horsies.core.caller_tx import StatementConnectionLost as StatementConnectionLost
from horsies.core.caller_tx import StatementFailureCause as StatementFailureCause
from horsies.core.caller_tx import StatementRefusalCode as StatementRefusalCode
from horsies.core.caller_tx import StatementRefusedByDatabase as StatementRefusedByDatabase
from horsies.core.caller_tx import StatementRefusedByHorsies as StatementRefusedByHorsies
from horsies.core.client_checks.bounds import definition_bounds
from horsies.core.compile import (
    compile_check_inputs,
    decode_config_problems,
    decode_defaults,
    decode_invalid_config,
    host_findings,
    host_problems_that_block,
)
from horsies._sites import SourceSite, caller_site
from horsies.core.outcome_map import reason_of
from horsies.core.refusals import decode_refusal
from horsies.core.wire_fields import required_field

if TYPE_CHECKING:
    from horsies._codes import ServeDeploy, ServeInvalid, ServeTransient

_MAX_NOTICE_HANDLERS: Final[int] = 32


# --- Configuration


@final
class Database:
    """The horsies PostgreSQL database (never logged). Defaults: `pool_size` 15 (the most connections of the pool of the process); `acquire_timeout` 30 s; `recycle_after`
    30 min; `tcp_user_timeout` 30 s; `log_statements` false. `pooler_session_url`: direct session URL when behind a
    transaction pooler. `log_statements`: log each SQL statement of the client as one INFO record on the `horsies.sql`
    logger.
    """

    __slots__ = (
        '_url',
        '_pool_size',
        '_acquire_timeout',
        '_recycle_after',
        '_tcp_user_timeout',
        '_pooler_session_url',
        '_log_statements',
        '_site',
    )
    _url: str
    _pool_size: int
    _acquire_timeout: timedelta
    _recycle_after: timedelta
    _tcp_user_timeout: timedelta
    _pooler_session_url: str | None
    _log_statements: bool
    _site: SourceSite | None

    def __init__(
        self,
        *,
        url: str,
        pool_size: int = _defaults.DATABASE_POOL_SIZE,
        acquire_timeout: timedelta = _defaults.DATABASE_ACQUIRE_TIMEOUT,
        recycle_after: timedelta = _defaults.DATABASE_RECYCLE_AFTER,
        tcp_user_timeout: timedelta = _defaults.DATABASE_TCP_USER_TIMEOUT,
        pooler_session_url: str | None = None,
        log_statements: bool = False,
    ) -> None:
        self._url = url
        self._pool_size = pool_size
        self._acquire_timeout = acquire_timeout
        self._recycle_after = recycle_after
        self._tcp_user_timeout = tcp_user_timeout
        self._pooler_session_url = pooler_session_url
        self._log_statements = log_statements
        self._site = caller_site()


@final
class RelayWake:
    """How a worker learns that an app database's outbox has new rows. Required; there is no fallback.
    `listen_on_database_url()`: LISTEN through the app database `url` (a worker refuses to start when `url` goes through a
    transaction pooler, where LISTEN does not work). `listen_on_session_url(url)`: LISTEN through a session-mode URL of the
    same database (never logged). `poll(every)`: no LISTEN; read the outbox every `every` (at least 100 ms, which keeps a
    busy poll off the app database).
    """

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
    """A separate application database; caller transactions on it defer every call into its outbox table.
    `url` is used by horsies to relay outbox rows and run live checks (never logged). `relay_wake` is required.
    `schema`: the schema of the app database that holds the outbox table (1 to 63 bytes, the PostgreSQL name limit).
    `name`: `[a-z][a-z0-9_]{0,62}`; an app declares at most 64 app databases.
    """

    __slots__ = ('_name', '_url', '_relay_wake', '_schema', '_site')
    _name: str
    _url: str
    _relay_wake: RelayWake
    _schema: str
    _site: SourceSite | None

    def __init__(self, name: str, *, url: str, relay_wake: RelayWake, schema: str = 'public') -> None:
        self._name = name
        self._url = url
        self._relay_wake = relay_wake
        self._schema = schema
        self._site = caller_site()


@final
class Cluster:
    """Cluster-wide settings registered by workers (all optional with defaults).
    Defaults: `stored_value_limit_bytes` 8,388,608 (8 MiB); `repeat_records` 1 day; `worker_snapshots` 7 days;
    `incident_records` 30 days; `batches_at_once` 4 (sizes live lock-table check); `lock_entries_for_other_apps` 1,000;
    `cluster_cap` `Cap.UNLIMITED`. Bounds: `stored_value_limit_bytes` 1 KiB to 256 MiB; `repeat_records`, `worker_snapshots`
    and `incident_records` are whole days, 1 to 1,825 (`horsies check` refuses a part of a day); `batches_at_once` 0 to 10,000.
    """

    __slots__ = (
        '_stored_value_limit_bytes',
        '_repeat_records',
        '_worker_snapshots',
        '_incident_records',
        '_batches_at_once',
        '_lock_entries_for_other_apps',
        '_cluster_cap',
        '_site',
    )
    _stored_value_limit_bytes: int
    _repeat_records: timedelta
    _worker_snapshots: timedelta
    _incident_records: timedelta
    _batches_at_once: int
    _lock_entries_for_other_apps: int
    _cluster_cap: Cap
    _site: SourceSite | None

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
        self._site = caller_site()


_DEFAULT_CLUSTER: Final[Cluster] = Cluster()
_DEFAULT_CLUSTER._site = None


@final
class WorkflowPolicy:
    """Workflow execution policy for a worker. `wake_up_crash_limit` (required): consecutive attributed wake-up crashes
    before quarantine. It also limits the wake-ups in a row of a run whose statement the database refuses. Defaults: `wake_up_time_limit` 60 s (max wall time per wake-up); `wake_up_time_slice` 10 s (step
    flush cadence); `linger` 2 s (how long a wake-up keeps its seat for a
    task step, a child run or a signal; a due run or task that finds no free seat takes it at once; slice + linger < time limit).
    Bounds: `wake_up_crash_limit` 1 to 1,000 (also in `TestRuntime`); `wake_up_time_limit` 1 s to 1 h; `wake_up_time_slice` 1 s to 10 min; `linger` 0 to 60 s.
    """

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
    """Shared child processes running `async def` bodies on async seats. `count`, `seats_per_process`, and
    `max_drain_time` are required. If a shared child process dies without a known culprit, each attempt that was running
    in it ends `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` (in `PROCESS_LOSS_CODES`). It runs again only if its retry policy
    lists that code; the retry runs alone in an isolated child process. A worker with no `IsolatedProcesses` starts one
    for it, in the place of one shared seat. Bounds: `count` 1 to 1,024; `seats_per_process` 1 to 1,000.
    """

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
    _database_step_connections: int | None
    _recycle_after_count: int | None
    _recycle_above_memory_bytes: int | None

    def __init__(
        self,
        *,
        count: int,
        seats_per_process: int,
        max_drain_time: timedelta,
        database_step_connections: int | None = None,
        recycle_after_count: int | None = None,
        recycle_above_memory_bytes: int | None = None,
    ) -> None:
        """`database_step_connections`: connections per child for database steps. Not set: as many as the pool of the
        wake-ups has, when a workflow of the mode of the group runs a database step. 0 disables database steps: the
        check refuses such a workflow. `recycle_*`: recycle child after count or memory threshold.
        """
        self._count = count
        self._seats_per_process = seats_per_process
        self._max_drain_time = max_drain_time
        self._database_step_connections = database_step_connections
        self._recycle_after_count = recycle_after_count
        self._recycle_above_memory_bytes = recycle_above_memory_bytes


@final
class SharedThreadProcesses:
    """Shared child processes running blocking `def` bodies on thread seats; same rules as `SharedAsyncProcesses`, except `seats_per_process` is 1 to 256.
    """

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
    _database_step_connections: int | None
    _recycle_after_count: int | None
    _recycle_above_memory_bytes: int | None

    def __init__(
        self,
        *,
        count: int,
        seats_per_process: int,
        max_drain_time: timedelta,
        database_step_connections: int | None = None,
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
    """Dedicated child processes each running a single isolated attempt or workflow wake-up (`count`: 1 to 1,024)."""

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
    """Hook run once in each new child process before any work, within `max_duration` (sync or async callable; failure or timeout stops the child and fails startup).
    """

    __slots__ = ('_function', '_max_duration')
    _function: Callable[[], None | Awaitable[None]]
    _max_duration: timedelta

    def __init__(self, function: Callable[[], None | Awaitable[None]], *, max_duration: timedelta) -> None:
        self._function = function
        self._max_duration = max_duration


class ParentCpu(Enum):
    """Where the worker's parent process runs. `SHARED` (default): the operating system places it on any CPU.
    `OWN_CORE`: on Linux, the parent process gets a CPU core of its own, so its beats and claims stay on time while task
    bodies use the other cores. Refusals at deploy (`DeployError`): `WORKER_PLACEMENT_NOT_ON_LINUX`,
    `WORKER_ALLOWED_CPUS_UNREADABLE`, `WORKER_TOO_FEW_CORES_FOR_OWN_CORE`, `WORKER_CPU_TOPOLOGY_UNREADABLE`,
    `WORKER_THREADS_UNLISTED`, `WORKER_THREADS_ABOVE_MAXIMUM`, `WORKER_THREAD_CPUS_REFUSED`.
    """

    SHARED = 'SHARED'
    OWN_CORE = 'OWN_CORE'


class ChildPreload(Enum):
    """What the children of the worker share on Linux, before they load the app. The worker starts one preload process,
    which imports this once, and forks each child from it. On another platform each child starts as a new process and
    this setting changes nothing.

    - `LIBRARY` (the default): horsies and its dependencies. Each child imports the app itself.
    - `APP`: the app too. The code of its modules runs once, in the preload process; a `ChildProcessStart` hook still
      runs in each child. Build a client or a connection in that hook and not at import. `serve()` refuses with
      `DeployError` `APP_PRELOAD_REFUSED` when the import of the app fails or leaves a thread or a socket open, and for
      a worker that your own program starts: only `horsies worker <app>` can share the app.
    - `NO_PRELOAD`: nothing. Each child starts as a new process, for example when code must patch a module before
      horsies imports it.
    """

    LIBRARY = 'LIBRARY'
    APP = 'APP'
    NO_PRELOAD = 'NO_PRELOAD'


@final
class Worker:
    """Worker profile run by `app.serve()`. Requires at least one child process group (`WORKER_HAS_NO_CHILD_PROCESSES`)
    and `workflows` when `Definitions.workflows` is non-empty (`WORKFLOW_POLICY_MISSING`). `prefetch_buffer`: attempts
    claimed ahead (`None`: none; incompatible with `Cluster.cluster_cap`). Defaults: `claim_lease` 60 s (claim expiry);
    `beat_interval` 30 s (heartbeat cadence); `self_stop_after` 120 s (stop before lease expiry); `liveness_margin` 30 s
    (reaper grace beyond `self_stop_after`); `shutdown_wait_limit` 300 s (drain timeout). Bounds: `claim_lease` 1 s to 1 h;
    `beat_interval` 1 s to 2 min; `self_stop_after` 2 s to 1 h; `liveness_margin` 1 s to 10 min. `parent_cpu`
    (`ParentCpu.SHARED` by default): `ParentCpu.OWN_CORE` gives the parent process a CPU core of its own on Linux (see `ParentCpu`). `child_preload`
    (`ChildPreload.LIBRARY` by default): what the children share before they load the app, on Linux (see `ChildPreload`).
    """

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
        '_child_preload',
        '_site',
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
    _child_preload: ChildPreload
    _site: SourceSite | None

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
        child_preload: ChildPreload = ChildPreload.LIBRARY,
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
        self._child_preload = child_preload
        self._site = caller_site()


@final
class Scheduler:
    """In-process schedule runner; multiple schedulers never fire the same slot twice. `check_interval`: whole seconds, 1 to 60 (default 1 s).
    """

    __slots__ = ('_check_interval', '_site')
    _check_interval: timedelta
    _site: SourceSite | None

    def __init__(self, *, check_interval: timedelta = _defaults.SCHEDULER_CHECK_INTERVAL) -> None:
        self._check_interval = check_interval
        self._site = caller_site()


class LogFormat(Enum):
    """Where the worker process and its child processes write the log records of the core (`Telemetry.logs`).

    - `TEXT` (the default): each record goes to Python `logging`, on the logger of its component (`horsies.worker`,
      `horsies.sql` and the others). Your `logging` configuration decides the levels, the handlers and the format.
    - `JSON`: each record is one JSON line on stderr, with the keys and the value forms of the Rust and TypeScript
      clients: `ts`, `level`, `logger`, `message`, `process`, the correlation fields (a run id as `to_text()` of the id
      gives it) and `exc`. The records do not reach the handlers, formatters or filters of Python `logging`. Your
      `logging` configuration still decides which records are written: the effective level of each `horsies.*` logger.
      The records that your own code logs stay with your `logging` configuration.
    """

    TEXT = 'TEXT'
    JSON = 'JSON'


@final
class Telemetry:
    """Logging, Prometheus metrics port (bound on localhost when set), and OTLP trace export. Defaults: text logs, off.
    """

    __slots__ = ('_logs', '_metrics_port', '_otlp_trace_endpoint', '_site')
    _logs: LogFormat
    _metrics_port: int | None
    _otlp_trace_endpoint: str | None
    _site: SourceSite | None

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
        self._site = caller_site()


_DEFAULT_TELEMETRY: Final[Telemetry] = Telemetry()
_DEFAULT_TELEMETRY._site = None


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


SCHEDULE_ROOT_PREFIX: Final[str] = 'sc_'
"""The text of a codec root of a schedule begins with this, as `CodecRoot::to_text` of the core writes it."""

HELD_CALL_ROOT_PREFIX: Final[str] = 'hc_'
"""The text of a codec root of a held call begins with this, as `CodecRoot::to_text` of the core writes it."""


@final
@dataclass(frozen=True)
class CodecScheduleRoot:
    """(`CodecRoot`) The root of a `STORED_SCHEDULE_INPUT`: the schedule's id, before any run exists."""

    id: UUID

    def to_text(self) -> str:
        return f'{SCHEDULE_ROOT_PREFIX}{self.id}'


@final
@dataclass(frozen=True)
class CodecHeldCallRoot:
    """(`CodecRoot`) The root of the `SIGNAL_PAYLOAD` and `MATCH_KEY_TEXT` of a signal or signal-or-start held in a caller transaction: the call's id, until the relay delivers it and encodes it again for the receiving run's tree (a destroyed key at that decode answers the call `ValueErased`).
    """

    id: UUID

    def to_text(self) -> str:
        return f'{HELD_CALL_ROOT_PREFIX}{self.id}'


"""The root of the tree whose key protects a value."""

type CodecRoot = TaskRunId | WorkflowRunId | CodecScheduleRoot | CodecHeldCallRoot
"""The root of the tree whose key protects a value: a task run, a workflow run, a schedule, or a held call. Every member has `to_text()`, one text form for a codec that derives one key id and does not branch on the kind.
"""


@final
@dataclass(frozen=True)
class CodecContext:
    """Metadata passed to `ValueCodec`: value `role` and the `root` of its tree (one key per tree: erasure of a tree is one key destroyed).
    """

    role: CodecRole
    root: CodecRoot


class ValueCodec(Protocol):
    """Encrypts or compresses stored values; every process must configure the same codec.
    An exception of `encode` or `decode` gives `DeployError(VALUE_CODEC_REFUSED)`; `decode` returning `None` gives `ValueErased`.
    """

    def encode(self, data: bytes, context: CodecContext) -> bytes: ...
    def decode(self, data: bytes, context: CodecContext) -> bytes | None:
        """Returns `None` when the encryption key has been destroyed (value erased)."""


@final
@dataclass(frozen=True)
class CheckSubject:
    """What a problem or a finding is about (a task, a workflow version, a schedule, a queue, a run limit, a setting),
    as the core writes it: `task charge`, `workflow order version 2`, `schedule nightly`. 1 to 1,024 bytes; a longer
    text is cut and ends with the truncation mark."""

    text: str


class DefaultedOption(Enum):
    """An option of a definition that has a default."""

    QUEUE = 'QUEUE'
    RETRY = 'RETRY'
    RETENTION = 'RETENTION'
    CANCEL_GRACE = 'CANCEL_GRACE'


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


class NoSourceCause(Enum):
    """Why a problem has no place in the user's source."""

    SERVER_SETTING = 'SERVER_SETTING'
    RUNTIME_STATE = 'RUNTIME_STATE'
    REMOVED_FROM_THIS_BUILD = 'REMOVED_FROM_THIS_BUILD'
    BUILD_SETTING = 'BUILD_SETTING'
    NOT_CAPTURED = 'NOT_CAPTURED'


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
    severity: Literal['PROBLEM', 'FINDING']
    subject: CheckSubject
    detail: str
    location: ProblemLocation


@final
class InvalidConfig(_RetryAfterCallChange):
    """`create` or `check` found problems in the configuration or the definitions (all at once, with no connection).
    `problems` lists each one. A finding (for example `BODY_SOURCE_NOT_AVAILABLE`) never refuses `create`."""

    __slots__ = ('_problems',)

    def __init__(self, *, problems: tuple[ConfigProblem, *tuple[ConfigProblem, ...]], call: CallName) -> None:
        listed = '; '.join(f'{problem.code} {problem.subject.text}: {problem.detail}' for problem in problems)
        super().__init__(
            code=ReasonCode.INVALID_CONFIG,
            subject=ReasonSubject(call=call, target=None),
            detail=f'{len(problems)} problem(s) in the configuration or the definitions: {listed}',
        )
        self._problems = problems

    @property
    def code(self) -> Literal[ReasonCode.INVALID_CONFIG]:
        return ReasonCode.INVALID_CONFIG

    @property
    def problems(self) -> tuple[ConfigProblem, *tuple[ConfigProblem, ...]]:
        return self._problems


@final
@dataclass(frozen=True)
class CheckPassed:
    """`check` found no problem that blocks a start. `findings` lists what does not block: a body that the check could
    not read (for example a body with no source) and an outcome that a body drops. `defaults` lists the defaults that
    each definition uses (queue, retry, retention, cancel grace), in the order of the definitions; `horsies check`
    prints one line for each: `[DEFAULT] queue (task charge): default (priority 50)`.
    """

    definitions: int
    builders_run: int
    findings: tuple[ConfigProblem, ...]
    defaults: tuple[DefinitionDefaults, ...]


def check(definitions: Definitions) -> Ok[CheckPassed] | Err[InvalidConfig]:
    """The checks of `horsies check`, with no worker and no database: the definitions, the graphs of the check inputs,
    retry policies, end hooks, run-limit keys, and the body scan (`_ = <horsies call>` included). It reads
    the source of the bodies."""
    # `CheckPassed.findings` is the findings of the core, then the findings of the client that the scan of the core cannot
    # read. A problem of the client that blocks is in `InvalidConfig`.
    bounds_read = definition_bounds(definitions)
    bounds = bounds_read.problems
    if not bounds_read.core_can_read:
        # The bridge cannot read these names or values: the bounds and the host findings are the whole answer.
        from horsies.core.client_checks import run_client_checks

        findings_of_host = host_findings(run_client_checks(definitions).host_problems)
        problems = (*bounds, *findings_of_host)
        return Err(InvalidConfig(problems=(problems[0], *problems[1:]), call=CallName.CHECK))
    inputs = compile_check_inputs(definitions)
    findings_of_host = host_findings(inputs['host_problems'])
    inputs['host_problems'] = host_problems_that_block(inputs['host_problems'])
    raw = _core.check_definitions(inputs)
    ok = required_field(raw, 'ok', 'app.check')
    if not isinstance(ok, bool):
        raise HorsiesDefect('app.check', f'core fact broken: the check answer ok is {ok!r}, not a bool')
    if ok and not bounds:
        core_findings = decode_config_problems(raw['findings'])
        return Ok(
            CheckPassed(
                # SAFETY: when `ok` is true the core puts the count of the definitions under `definitions` as an int.
                definitions=int(cast('int', raw['definitions'])),
                # SAFETY: when `ok` is true the core puts the count of the builders it ran under `builders_run` as an int.
                builders_run=int(cast('int', raw['builders_run'])),
                findings=(*core_findings, *findings_of_host),
                defaults=decode_defaults(raw['defaults']),
            )
        )
    core_problems = (
        ()
        if ok
        else decode_invalid_config(required_field(raw, 'problems', 'app.check'), CallName.CHECK).problems
    )
    problems = (*core_problems, *bounds, *findings_of_host)
    return Err(InvalidConfig(problems=(problems[0], *problems[1:]), call=CallName.CHECK))


# --- Caller transactions and outbox


class AsyncDbConnection(Protocol):
    """An async driver connection in an open transaction. horsies adapts `psycopg.AsyncConnection` and
    `asyncpg.Connection`; both have this positional form.
    """

    def execute(self, query: LiteralString, params: Sequence[object], /) -> Awaitable[object]: ...


@final
class SendItem[In]:
    """One item of `send_batch`. It has no key: a keyed item goes to `send_batch_keyed`."""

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
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> None:
        self._input = input
        self._key = None
        self._deadline = deadline
        self._delay = delay
        self._priority = priority
        self._retention = retention
        self._queue = queue


@final
class KeyedSendItem[In]:
    """One item of `send_batch_keyed`: an input and its key."""

    __slots__ = ('_input', '_key', '_deadline', '_delay', '_priority', '_retention', '_queue')
    _input: In
    _key: Once
    _deadline: Deadline | None
    _delay: timedelta | datetime | None
    _priority: int | None
    _retention: Retention | None
    _queue: Queue | None

    def __init__(
        self,
        input: In,
        *,
        key: Once,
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
    """One item of `start_batch`. It has no key and no queue (a workflow call has no queue)."""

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
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._input = input
        self._key = None
        self._deadline = deadline
        self._delay = delay
        self._priority = priority
        self._retention = retention


@final
class KeyedStartItem[In]:
    """One item of `start_batch_keyed`: an input and its key."""

    __slots__ = ('_input', '_key', '_deadline', '_delay', '_priority', '_retention')
    _input: In
    _key: Once
    _deadline: timedelta | None
    _delay: timedelta | datetime | None
    _priority: int | None
    _retention: Retention | None

    def __init__(
        self,
        input: In,
        *,
        key: Once,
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


# --- Lists, sub-surfaces, and operations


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
    """Filter for `ops.list_runs`. Filters accepting `before` return only runs recorded before that UTC timestamp.
    Passing a plain `str` name matches all registered versions of that definition (`InvalidCall(NAME_INVALID)` if bad).
    """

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
        """With no `state`: the open task runs, then the ended task runs that did not complete (failed, cancelled, deadline
        passed). With `state`: the open task runs in that state. Completed task runs are read from the feed.
        """
        scope: wo.ListRunsReqFilterTaskRunsScope = (
            wo.ListRunsReqFilterTaskRunsScopeOpenAndNotCompleted()
            if state is None
            # SAFETY: the value of an open state is the text of the wire literal of the same name.
            else wo.ListRunsReqFilterTaskRunsScopeOpenInState(state=cast('Any', state.value))
        )
        return RunFilter(wo.ListRunsReqFilterTaskRuns(target=_task_target(task), scope=scope, before=before))

    @overload
    @staticmethod
    def workflow_runs(
        *,
        workflow: AnyWorkflow | str | None = None,
        state: WorkflowRunStateCode | None = None,
        before: datetime | None = None,
    ) -> RunFilter:
        """The workflow runs in `state`, or every one. A run is in a state or it ended: `state` and `end` exclude each other.
        """
    @overload
    @staticmethod
    def workflow_runs(
        *,
        workflow: AnyWorkflow | str | None = None,
        end: RunEndKind | None = None,
        before: datetime | None = None,
    ) -> RunFilter:
        """The workflow runs that ended with `end`, or every one."""
    @staticmethod
    def workflow_runs(
        *,
        workflow: AnyWorkflow | str | None = None,
        state: WorkflowRunStateCode | None = None,
        end: RunEndKind | None = None,
        before: datetime | None = None,
    ) -> RunFilter:
        """The workflow runs in `state`, or every one. A run is in a state or it ended: `state` and `end` exclude each other.

        The workflow runs that ended with `end`, or every one.
        """
        if state is not None and end is not None:
            raise HorsiesDefect('RunFilter.workflow_runs', 'the arguments state and end exclude each other: give one of the two')
        scope: wo.ListRunsReqFilterWorkflowRunsScope
        if end is not None:
            # SAFETY: the value of a `RunEndKind` is the text of the wire literal of the same name.
            scope = wo.ListRunsReqFilterWorkflowRunsScopeEndedAs(end=cast('Any', end.value))
        elif state is not None:
            # SAFETY: the value of a `WorkflowRunStateCode` is the text of the wire literal of the same name.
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
        # SAFETY: the value of a `QuarantineReason` is the text of the wire literal of the same name.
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
        """`CLAIMED`, `RUNNING` and `CANCELLING` task runs (bounded scan of up to 10,000 open entries per page; check `page.next_page` even if `page.items` is empty).
        """
        target: wo.ListRunsReqFilterLiveTaskRunsTarget = (
            wo.ListRunsReqFilterLiveTaskRunsTargetEveryTask()
            if task is None
            else wo.ListRunsReqFilterLiveTaskRunsTargetTask(name=task if isinstance(task, str) else task.name)
        )
        return RunFilter(wo.ListRunsReqFilterLiveTaskRuns(target=target, before=None))

    @staticmethod
    def children_of(run: AnyWorkflowRunRef) -> RunFilter:
        return RunFilter(wo.ListRunsReqFilterChildrenOf(parent=run.id._uuid))

    @staticmethod
    def steps_of(run: AnyWorkflowRunRef) -> RunFilter:
        return RunFilter(wo.ListRunsReqFilterStepsOf(run=run.id._uuid))

    @staticmethod
    def reruns_of(run: TaskRunRef[object, object, object] | AnyWorkflowRunRef) -> RunFilter:
        kind: Literal['task', 'workflow'] = 'task' if isinstance(run, TaskRunRef) else 'workflow'
        return RunFilter(
            wo.ListRunsReqFilterRerunsOf(source=wo.ListRunsReqFilterRerunsOfSource(kind=kind, id=run.id._uuid))
        )



type _OpenTaskState = Literal[
    TaskRunStateCode.WAITING,
    TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
    TaskRunStateCode.CLAIMED,
    TaskRunStateCode.RUNNING,
    TaskRunStateCode.CANCELLING,
]

# SAFETY: an ASGI message is the `MutableMapping[str, Any]` of the ASGI spec, the type that FastAPI and Starlette give a
# mounted app (a narrower type does not mount, see tests/typing/test_driver_connections.py); each read narrows the value.
type _AsgiMessage = MutableMapping[str, Any]  # kein-slop: ignore[no-unsafe-dict-values] -- the ASGI spec types the message values as Any


class AsgiApp(Protocol):
    """Standard ASGI 3.0 callable interface (external server boundary; mount in uvicorn, Starlette, or FastAPI)."""

    async def __call__(
        self,
        scope: _AsgiMessage,
        receive: Callable[[], Awaitable[_AsgiMessage]],
        send: Callable[[_AsgiMessage], Awaitable[None]],
    ) -> None: ...


@final
@dataclass(frozen=True)
class ReplayQuarantineGroup:
    """Live runs of one workflow version that would quarantine at the same first difference (`runs` samples up to 100 ids; `total` counts all).
    """

    workflow_name: str
    workflow_version: int
    first_difference: str
    runs: tuple[WorkflowRunId, ...]
    total: int


class ReplayCouldNotTestReason(Enum):
    """Why a live run could not be replayed."""

    NO_BODY_IN_THIS_BUILD = 'NO_BODY_IN_THIS_BUILD'
    """This build has no code for the run's workflow version."""
    READ_FAILED = 'READ_FAILED'
    """Reading the run's recorded steps failed."""
    RUN_ENDED_DURING_TEST = 'RUN_ENDED_DURING_TEST'
    """The run ended while the replay ran."""
    BODY_NEW_SEGMENT_REFUSED = 'BODY_NEW_SEGMENT_REFUSED'
    """The body called `new_segment` and the call was refused during the replay (open steps remain, or the carried value is too large or does not encode).
    """
    BODY_WORKFLOW_FAILED = 'BODY_WORKFLOW_FAILED'
    """The body returned a declared workflow failure during the replay."""
    BODY_CALL_INVALID = 'BODY_CALL_INVALID'
    """The body called a context method with an argument that the call refuses."""
    BODY_CALL_DEFERRED = 'BODY_CALL_DEFERRED'
    """The body made a recorded call that the next wake-up makes again."""
    RECORD_UNREADABLE = 'RECORD_UNREADABLE'
    """A recorded step of the run could not be decoded."""


@final
@dataclass(frozen=True)
class NoStepReached:
    """(`ReplayCouldNotTestGroup.step`) The replay stopped before it reached any step."""


@final
@dataclass(frozen=True)
class ReplayCouldNotTestGroup:
    """Live runs of one workflow version that stopped at the same 1-based `step` (or `NoStepReached`) for the same `reason` (`runs` samples up to 100 ids; `total` counts all).
    """

    workflow_name: str
    workflow_version: int
    step: int | NoStepReached
    reason: ReplayCouldNotTestReason
    runs: tuple[WorkflowRunId, ...]
    total: int


@final
@dataclass(frozen=True)
class ReplayReport:
    """`tested` live runs were replayed; `not_tested` exceeded `max_runs`; `could_not_test` lists runs that were within `max_runs` but could not be replayed (a run counted there is in neither `tested` nor `not_tested`). The outcome of `replay_test` says which case holds.
    """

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
    STOP_SIGNAL = 'STOP_SIGNAL'
    DRAIN_REQUEST = 'DRAIN_REQUEST'


@final
@dataclass(frozen=True)
class WorkerStopped:
    cause: WorkerStopCause
    stopped_at: datetime


# SAFETY: `raw` is the answer dict of the native serve call; the function reads only the keys the core sets for `ok`.
def decode_serve_outcome(
    raw: dict[str, object],
) -> Ok[WorkerStopped] | Err[InvalidCall[ServeInvalid] | DeployError[ServeDeploy] | TransientError[ServeTransient]]:
    ok = required_field(raw, 'ok', 'app.serve')
    if not isinstance(ok, bool):
        raise HorsiesDefect('app.serve', f'core fact broken: the serve answer ok is {ok!r}, not a bool')
    if ok:
        cause = WorkerStopCause(str(raw['cause']))
        # SAFETY: when `ok` is true the core puts the stop time in microseconds under `stopped_at_us` as an int.
        us = int(cast('int', raw['stopped_at_us']))
        stopped_at = datetime.fromtimestamp(us / 1_000_000, tz=timezone.utc)
        return Ok(WorkerStopped(cause=cause, stopped_at=stopped_at))
    # SAFETY: when `ok` is false the core puts the refusal bytes under `refusal_meta`.
    meta = cast('bytes', raw['refusal_meta'])
    refusal = decode_refusal(meta)
    return Err(
        # SAFETY: the core refuses `serve` only with the reasons that the catalog lists for it; the cast names them.
        cast('InvalidCall[ServeInvalid] | DeployError[ServeDeploy] | TransientError[ServeTransient]', reason_of(refusal, CallName.SERVE))
    )




# The calls of the app are written by tools/gen_app_calls.py in horsies/_app_calls.py; the names are public here.
from horsies._app_calls import (  # noqa: E402
    AsyncCallerTransaction as AsyncCallerTransaction,
    AsyncFeed as AsyncFeed,
    AsyncHorsies as AsyncHorsies,
    AsyncLimits as AsyncLimits,
    AsyncNoWaitApp as AsyncNoWaitApp,
    AsyncOps as AsyncOps,
    AsyncOutboxTransaction as AsyncOutboxTransaction,
    AsyncQueues as AsyncQueues,
    AsyncSchedules as AsyncSchedules,
)
