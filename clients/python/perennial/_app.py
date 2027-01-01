"""Perennial public API, Python client: async app, configuration, caller transactions, checks, and sub-surfaces."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, LiteralString, Protocol, cast, final
from uuid import UUID

import perennial._core as _core
from perennial._catalog import defaults as _defaults
from perennial._catalog import wire_ops as wo
from perennial._definitions import (
    _NOT_SET,
    _NotSetType,
    AnyTask,
    AnyWorkflow,
    StartBy,
    Definitions,
    Once,
    Queue,
    Retention,
)
from perennial._outcomes import Err, Ok
from perennial._reasons import (
    CallName,
    CheckProblemCode as CheckProblemCode,
    PerennialDefect,
    DeployError,
    InvalidCall,
    QuarantineReason,
    ReasonCode,
    ReasonSubject,
    _RetryAfterCallChange,
    TransientError,
)
from perennial._runs import (
    RunEndKind,
    TaskRunId,
    TaskRunStateCode,
    WorkflowRunId,
    AnyWorkflowRunRef,
    TaskRunRef,
    WorkflowRunStateCode,
)
from perennial.core.caller_tx import AsyncStepConnection as AsyncStepConnection
from perennial.core.caller_tx import DatabaseStatementFailed as DatabaseStatementFailed
from perennial.core.caller_tx import StatementAnswer as StatementAnswer
from perennial.core.caller_tx import StatementConnectionLost as StatementConnectionLost
from perennial.core.caller_tx import StatementFailureCause as StatementFailureCause
from perennial.core.caller_tx import StatementRefusalCode as StatementRefusalCode
from perennial.core.caller_tx import StatementRefusedByDatabase as StatementRefusedByDatabase
from perennial.core.caller_tx import StatementRefusedByEngine as StatementRefusedByEngine
from perennial.core.client_checks.bounds import definition_bounds
from perennial.core.compile import (
    compile_check_inputs,
    decode_config_problems,
    decode_defaults,
    decode_invalid_config,
    host_findings,
    host_problems_that_block,
)
from perennial._sites import SourceSite, caller_site
from perennial.core.outcome_map import reason_of
from perennial.core.refusals import decode_refusal
from perennial.core.wire_fields import required_field
from perennial.core.wire_sends import start_deadline

if TYPE_CHECKING:
    from perennial._codes import ServeDeploy, ServeInvalid, ServeTransient

_MAX_NOTICE_HANDLERS: Final[int] = 32


# --- Configuration


@final
class IdleClose:
    """When a pool closes a connection that no call takes: `IdleClose.NEVER` or `IdleClose.after(wait)`."""

    __slots__ = ('_wait',)
    _wait: timedelta | None
    NEVER: ClassVar[IdleClose]

    def __init__(self, _wait: timedelta | None) -> None:
        self._wait = _wait

    @staticmethod
    def after(wait: timedelta) -> IdleClose:
        """Close a pooled connection that waited this long for a call."""
        return IdleClose(wait)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, IdleClose) and self._wait == other._wait

    def __hash__(self) -> int:
        return hash(('IdleClose', self._wait))

    def __repr__(self) -> str:
        return 'IdleClose.NEVER' if self._wait is None else f'IdleClose.after({self._wait!r})'


IdleClose.NEVER = IdleClose(None)


@final
class Database:
    """The Perennial PostgreSQL database (never logged). Defaults: `pool_size` 15 (the most connections of the pool of the process); `acquire_timeout` 30 s; `recycle_after`
    30 min; `close_idle_after` 10 min; `tcp_user_timeout` 30 s; `log_statements` false. `pooler_session_url`: direct session URL when behind a
    transaction pooler. `log_statements`: log each SQL statement of the client as one INFO record on the `perennial.sql`
    logger.
    """

    __slots__ = (
        '_url',
        '_pool_size',
        '_acquire_timeout',
        '_recycle_after',
        '_close_idle_after',
        '_tcp_user_timeout',
        '_pooler_session_url',
        '_log_statements',
        '_site',
    )
    _url: str
    _pool_size: int
    _acquire_timeout: timedelta
    _recycle_after: timedelta
    _close_idle_after: IdleClose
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
        close_idle_after: IdleClose = IdleClose.after(_defaults.DATABASE_CLOSE_IDLE_AFTER),
        tcp_user_timeout: timedelta = _defaults.DATABASE_TCP_USER_TIMEOUT,
        pooler_session_url: str | None = None,
        log_statements: bool = False,
    ) -> None:
        self._url = url
        self._pool_size = pool_size
        self._acquire_timeout = acquire_timeout
        self._recycle_after = recycle_after
        self._close_idle_after = close_idle_after
        self._tcp_user_timeout = tcp_user_timeout
        self._pooler_session_url = pooler_session_url
        self._log_statements = log_statements
        self._site = caller_site()


@final
class RelayWake:
    """How a worker learns that an app database's outbox has new rows. Required.
    A relay that listens polls until its LISTEN works, when the database does not answer.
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
    `url` is used by Perennial to relay outbox rows and run live checks (never logged). `relay_wake` is required.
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
class WorkflowPolicy:
    """Workflow execution policy for a worker. `wake_up_crash_limit` (required): the count of failed
    wake-ups that quarantines a run. These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, a body that does not stop, a statement that the database refuses for a cause that stays, a stored row or an answer of the database that breaks its contract, and a value codec that fails on the value that ends the run. A stop, a lost worker and a database failure that can clear do not count. A wake-up that ran well starts the count again. Defaults: `wake_up_time_limit` 60 s (max wall time per wake-up); `wake_up_time_slice` 10 s (step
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

    - `LIBRARY` (the default): Perennial and its dependencies. Each child imports the app itself.
    - `APP`: the app too. The code of its modules runs once, in the preload process; a `ChildProcessStart` hook still
      runs in each child. Build a client or a connection in that hook and not at import. `serve()` refuses with
      `DeployError` `APP_PRELOAD_REFUSED` when the import of the app fails or leaves a thread or a socket open, and for
      a worker that your own program starts: only `perennial worker <app>` can share the app.
    - `NO_PRELOAD`: nothing. Each child starts as a new process, for example when code must patch a module before
      Perennial imports it.
    """

    LIBRARY = 'LIBRARY'
    APP = 'APP'
    NO_PRELOAD = 'NO_PRELOAD'


@final
class Worker:
    """Worker profile run by `app.serve()`. Requires at least one child process group (`WORKER_HAS_NO_CHILD_PROCESSES`)
    and `workflows` when `Definitions.workflows` is non-empty (`WORKFLOW_POLICY_MISSING`). `prefetch_buffer`: attempts
    claimed ahead (`None`: none; incompatible with `Cluster.cluster_cap` of the definitions). Defaults: `claim_lease` 60 s (claim expiry);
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
    """In-process schedule runner; multiple schedulers never fire the same slot twice. `check_interval`: whole seconds,
    1 to 60 (default 1 s). A worker fires schedules, the ones of `Definitions.schedules` and the data schedules of the
    database (`schedules.create`), only when its app has `scheduler=`. `perennial check` gives the finding
    `WORKER_HAS_NO_SCHEDULER` for a worker that lists schedules and has none."""

    __slots__ = ('_check_interval', '_site')
    _check_interval: timedelta
    _site: SourceSite | None

    def __init__(self, *, check_interval: timedelta = _defaults.SCHEDULER_CHECK_INTERVAL) -> None:
        self._check_interval = check_interval
        self._site = caller_site()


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

    TEXT = 'TEXT'
    JSON = 'JSON'


@final
class MetricsEndpoint:
    """Where a worker serves its Prometheus metrics and its health probes (`/metrics`, `/livez`, `/readyz`).

    - `port`: a TCP port, 1 to 65,535.
    - `host`: the host name or IP address that it listens on, 1 to 253 bytes; an IPv6 address without brackets. With
      `localhost` (the default) only the same machine or container reaches it. `0.0.0.0` listens on every IPv4 address,
      for a Prometheus or a Kubernetes probe that comes from outside. The endpoint has no authentication.
    """

    __slots__ = ('_port', '_host')
    _port: int
    _host: str

    def __init__(self, *, port: int, host: str = 'localhost') -> None:
        self._port = port
        self._host = host


@final
class Telemetry:
    """Logging, the metrics endpoint of the worker, and OTLP trace export. Defaults: text logs, no endpoint, no export."""

    __slots__ = ('_logs', '_metrics', '_otlp_trace_endpoint', '_site')
    _logs: LogFormat
    _metrics: MetricsEndpoint | None
    _otlp_trace_endpoint: str | None
    _site: SourceSite | None

    def __init__(
        self,
        *,
        logs: LogFormat = LogFormat.TEXT,
        metrics: MetricsEndpoint | None = None,
        otlp_trace_endpoint: str | None = None,
    ) -> None:
        self._logs = logs
        self._metrics = metrics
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
@dataclass(frozen=True, slots=True)
class CodecScheduleRoot:
    """(`CodecRoot`) The root of a `STORED_SCHEDULE_INPUT`: the schedule's id, before any run exists."""

    id: UUID

    def to_text(self) -> str:
        return f'{SCHEDULE_ROOT_PREFIX}{self.id}'


@final
@dataclass(frozen=True, slots=True)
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
@dataclass(frozen=True, slots=True)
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
@dataclass(frozen=True, slots=True)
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
    OUTPUT_LIMIT = 'OUTPUT_LIMIT'


@final
@dataclass(frozen=True, slots=True)
class UsedDefault:
    """A default that a definition uses: the option, and its value as `check` prints it (`default (priority 50)`,
    `none (at most one attempt)`, `7 days`, `forever`, `5 s`)."""

    option: DefaultedOption
    value: str


@final
@dataclass(frozen=True, slots=True)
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
@dataclass(frozen=True, slots=True)
class SourceLocation:
    """A place in a source file of the user's program; `line` and `column` count from 1."""

    file: str
    line: int
    column: int


@final
@dataclass(frozen=True, slots=True)
class NoSourceLocation:
    """A problem with no place in the user's source; `cause` says why."""

    cause: NoSourceCause


type ProblemLocation = SourceLocation | NoSourceLocation


@final
@dataclass(frozen=True, slots=True)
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
@dataclass(frozen=True, slots=True)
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
    # `CheckPassed.findings` is the findings of the core, then the findings of the client that the scan of the core cannot
    # read. A problem of the client that blocks is in `InvalidConfig`.
    bounds_read = definition_bounds(definitions)
    bounds = bounds_read.problems
    if not bounds_read.core_can_read:
        # The bridge cannot read these names or values: the bounds and the host findings are the whole answer.
        from perennial.core.client_checks import run_client_checks

        findings_of_host = host_findings(run_client_checks(definitions).host_problems)
        problems = (*bounds, *findings_of_host)
        return Err(InvalidConfig(problems=(problems[0], *problems[1:]), call=CallName.CHECK))
    inputs = compile_check_inputs(definitions)
    findings_of_host = host_findings(inputs['host_problems'])
    inputs['host_problems'] = host_problems_that_block(inputs['host_problems'])
    raw = _core.check_definitions(inputs)
    ok = required_field(raw, 'ok', 'app.check')
    if not isinstance(ok, bool):
        raise PerennialDefect('app.check', f'core fact broken: the check answer ok is {ok!r}, not a bool')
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
    """An async driver connection in an open transaction. Perennial adapts `psycopg.AsyncConnection` and
    `asyncpg.Connection`; both have this positional form.
    """

    def execute(self, query: LiteralString, params: Sequence[object], /) -> Awaitable[object]: ...


@final
class SendItem[In]:
    """One item of `send_batch`. It has no key: a keyed item goes to `send_batch_keyed`."""

    __slots__ = ('_input', '_key', '_start_by', '_delay', '_priority', '_retention', '_queue')
    _input: In
    _key: Once | None
    _start_by: StartBy | None
    _delay: timedelta | datetime | None
    _priority: int | None
    _retention: Retention | None
    _queue: Queue | None

    def __init__(
        self,
        input: In,
        *,
        start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> None:
        self._input = input
        self._key = None
        self._start_by = start_by
        self._delay = delay
        self._priority = priority
        self._retention = retention
        self._queue = queue


@final
class KeyedSendItem[In]:
    """One item of `send_batch_keyed`: an input and its key."""

    __slots__ = ('_input', '_key', '_start_by', '_delay', '_priority', '_retention', '_queue')
    _input: In
    _key: Once
    _start_by: StartBy | None
    _delay: timedelta | datetime | None
    _priority: int | None
    _retention: Retention | None
    _queue: Queue | None

    def __init__(
        self,
        input: In,
        *,
        key: Once,
        start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> None:
        self._input = input
        self._key = key
        self._start_by = start_by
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
        deadline: timedelta | _NotSetType = _NOT_SET,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._input = input
        self._key = None
        self._deadline = start_deadline('StartItem', deadline)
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
        deadline: timedelta | _NotSetType = _NOT_SET,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._input = input
        self._key = key
        self._deadline = start_deadline('KeyedStartItem', deadline)
        self._delay = delay
        self._priority = priority
        self._retention = retention


# --- Lists, sub-surfaces, and operations


type OpenTaskRunState = Literal[
    TaskRunStateCode.WAITING,
    TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
    TaskRunStateCode.CLAIMED,
    TaskRunStateCode.RUNNING,
    TaskRunStateCode.CANCELLING,
]
type OpenWorkflowRunState = Literal[
    WorkflowRunStateCode.ACTIVE,
    WorkflowRunStateCode.PAUSED,
    WorkflowRunStateCode.ENDING,
]

NOT_COMPLETED_ENDS: Final[frozenset[RunEndKind]] = frozenset(
    {RunEndKind.FAILED, RunEndKind.CANCELLED, RunEndKind.DEADLINE_PASSED}
)
"""The ends of a run that did not complete: `FAILED`, `CANCELLED` and `DEADLINE_PASSED`."""


class ChildRuns(Enum):
    """Whether a list of ended workflow runs holds the child runs too."""

    INCLUDED = 'INCLUDED'
    LEFT_OUT = 'LEFT_OUT'


_EVERY_OPEN_TASK_STATE: Final[frozenset[OpenTaskRunState]] = frozenset(
    (
        TaskRunStateCode.WAITING,
        TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
        TaskRunStateCode.CLAIMED,
        TaskRunStateCode.RUNNING,
        TaskRunStateCode.CANCELLING,
    )
)
_EVERY_OPEN_WORKFLOW_STATE: Final[frozenset[OpenWorkflowRunState]] = frozenset(
    (WorkflowRunStateCode.ACTIVE, WorkflowRunStateCode.PAUSED, WorkflowRunStateCode.ENDING)
)
_EVERY_END: Final[frozenset[RunEndKind]] = frozenset(RunEndKind)
_EVERY_QUARANTINE_REASON: Final[frozenset[QuarantineReason]] = frozenset(QuarantineReason)


def _task_target(task: AnyTask | str | None) -> wo.ListRunsReqFilterOpenTaskRunsTarget:
    if task is None:
        return wo.ListRunsReqFilterOpenTaskRunsTargetEveryTask()
    name = task if isinstance(task, str) else task.name
    return wo.ListRunsReqFilterOpenTaskRunsTargetTask(name=name)


def _wf_target(workflow: AnyWorkflow | str | None) -> wo.ListRunsReqFilterEndedWorkflowRunsTarget:
    if workflow is None:
        return wo.ListRunsReqFilterEndedWorkflowRunsTargetEveryWorkflow()
    if isinstance(workflow, str):
        return wo.ListRunsReqFilterEndedWorkflowRunsTargetAllVersions(name=workflow)
    return wo.ListRunsReqFilterEndedWorkflowRunsTargetOneVersion(name=workflow.name, version=workflow.version)


@final
class RunFilter:
    """The filter of `ops.list_runs`: one list for each question. A `task` or a `workflow` is a definition or a
    registered name. A workflow definition names one version, and a name names every version (`InvalidCall(NAME_INVALID)` for a wrong
    name). A set of states, ends or reasons that is left out is every one; an empty set is an `InvalidCall`. `before`
    holds only runs whose time is before that UTC time: the time of the id of an open run, the end of an ended run, and
    the start of the quarantine of a quarantined run.
    """

    __slots__ = ('_wire_filter',)
    _wire_filter: wo.ListRunsReqFilter

    def __init__(self, wire_filter: wo.ListRunsReqFilter) -> None:
        self._wire_filter = wire_filter

    @staticmethod
    def open_task_runs(
        *,
        task: AnyTask | str | None = None,
        states: frozenset[OpenTaskRunState] = _EVERY_OPEN_TASK_STATE,
        before: datetime | None = None,
    ) -> RunFilter:
        """The task runs that did not end, the newest first, the runs of steps included."""
        return RunFilter(
            wo.ListRunsReqFilterOpenTaskRuns(target=_task_target(task), states=sorted(state.value for state in states), before=before)
        )

    @staticmethod
    def ended_task_runs(
        *,
        task: AnyTask | str | None = None,
        ends: frozenset[RunEndKind] = _EVERY_END,
        before: datetime | None = None,
    ) -> RunFilter:
        """The task runs that ended, the last end first. The runs of steps are left out: `steps_of` lists them.
        `ends=NOT_COMPLETED_ENDS`: the runs that did not complete."""
        return RunFilter(
            wo.ListRunsReqFilterEndedTaskRuns(target=_task_target(task), ends=sorted(end.value for end in ends), before=before)
        )

    @staticmethod
    def open_workflow_runs(
        *,
        workflow: AnyWorkflow | str | None = None,
        states: frozenset[OpenWorkflowRunState] = _EVERY_OPEN_WORKFLOW_STATE,
        before: datetime | None = None,
    ) -> RunFilter:
        """The workflow runs that did not end and are not quarantined, the newest first, child runs included."""
        return RunFilter(
            wo.ListRunsReqFilterOpenWorkflowRuns(target=_wf_target(workflow), states=sorted(state.value for state in states), before=before)
        )

    @staticmethod
    def ended_workflow_runs(
        *,
        children: ChildRuns,
        workflow: AnyWorkflow | str | None = None,
        ends: frozenset[RunEndKind] = _EVERY_END,
        before: datetime | None = None,
    ) -> RunFilter:
        """The workflow runs that ended, the last end first. `ends=NOT_COMPLETED_ENDS`: the runs that did not
        complete."""
        return RunFilter(
            wo.ListRunsReqFilterEndedWorkflowRuns(
                target=_wf_target(workflow), ends=sorted(end.value for end in ends), children=children.value, before=before
            )
        )

    @staticmethod
    def quarantined_workflow_runs(
        *,
        workflow: AnyWorkflow | str | None = None,
        reasons: frozenset[QuarantineReason] = _EVERY_QUARANTINE_REASON,
        before: datetime | None = None,
    ) -> RunFilter:
        """The quarantined workflow runs, also the ones that were paused or ending, child runs included."""
        return RunFilter(
            wo.ListRunsReqFilterQuarantinedWorkflowRuns(
                target=_wf_target(workflow), reasons=sorted(reason.value for reason in reasons), before=before
            )
        )

    @staticmethod
    def children_of(run: AnyWorkflowRunRef) -> RunFilter:
        """The child runs of a workflow run, in step order."""
        return RunFilter(wo.ListRunsReqFilterChildrenOf(parent=run.id._uuid))

    @staticmethod
    def steps_of(run: AnyWorkflowRunRef) -> RunFilter:
        """The task runs of the steps of a workflow run, in step order."""
        return RunFilter(wo.ListRunsReqFilterStepsOf(run=run.id._uuid))

    @staticmethod
    def reruns_of(run: TaskRunRef[object, object, object] | AnyWorkflowRunRef) -> RunFilter:
        """The reruns of a run, the newest first."""
        kind: Literal['task', 'workflow'] = 'task' if isinstance(run, TaskRunRef) else 'workflow'
        return RunFilter(
            wo.ListRunsReqFilterRerunsOf(source=wo.ListRunsReqFilterRerunsOfSource(kind=kind, id=run.id._uuid))
        )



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


class WebAccessLevel(Enum):
    """What one caller of the web UI may do."""

    NO_ACCESS = 'NO_ACCESS'
    """The answer is 403, and it tells nothing about the database."""
    VIEW = 'VIEW'
    """The caller reads the runs and their values, and gives no command."""
    VIEW_AND_COMMAND = 'VIEW_AND_COMMAND'
    """The caller also gives commands, when the web UI was made with `allow_commands=True`."""


@final
@dataclass(frozen=True, slots=True)
class AccessRuleFailed:
    """The rule of `WebAccess.checked_by` could not decide, for example because a session store is down. The caller gets
    503 `ACCESS_RULE_FAILED`. The log gets `cause` once, and the caller never."""

    cause: str


@final
@dataclass(frozen=True, slots=True)
class WebAccessRequest:
    """One request of the web UI, for the rule of `WebAccess.checked_by`. `path` is the path below the mount, such as
    `/api/tasks`, percent-encoded and with no query. `headers` has each name in lower case; the values of a name that the
    request gives more than once are joined."""

    method: str
    path: str
    headers: Mapping[str, str]


@final
@dataclass(frozen=True, slots=True)
class _CheckedByRule:
    rule: Callable[[WebAccessRequest], Awaitable[Ok[WebAccessLevel] | Err[AccessRuleFailed]]]


@final
@dataclass(frozen=True, slots=True)
class _OpenToEveryCaller:
    hosts: tuple[str, ...]


def _rule_of(rule: Callable[[WebAccessRequest], Awaitable[Ok[WebAccessLevel] | Err[AccessRuleFailed]]]) -> Callable[[WebAccessRequest], Awaitable[Ok[WebAccessLevel] | Err[AccessRuleFailed]]]:
    """`rule`, from an app that a type checker may not have read. A value that cannot be called is a defect."""
    if not callable(rule):
        raise PerennialDefect('WebAccess.checked_by', f'rule is {rule!r}; it is an async function of one WebAccessRequest')
    return rule


def _host_list(hosts: Sequence[str]) -> tuple[str, ...]:
    """A text is a sequence of its letters, each one a possible host name, so the type checker lets it pass."""
    if isinstance(hosts, str):
        raise PerennialDefect('WebAccess.open_to_every_caller', f'hosts is a list of names, such as [{hosts!r}], not a text')
    return tuple(hosts)


@final
class WebAccess:
    """Who reaches the web UI: `WebAccess.checked_by(rule)` or `WebAccess.open_to_every_caller(hosts=[...])`. The page
    itself holds no fact of a run, so each caller gets it; the rule decides about every read and every command."""

    __slots__ = ('_callers',)
    _callers: _CheckedByRule | _OpenToEveryCaller

    def __init__(self, callers: _CheckedByRule | _OpenToEveryCaller) -> None:
        self._callers = callers

    @staticmethod
    def checked_by(rule: Callable[[WebAccessRequest], Awaitable[Ok[WebAccessLevel] | Err[AccessRuleFailed]]]) -> WebAccess:
        """`rule` answers for each read and each command: `Ok(level)`, or `Err(AccessRuleFailed(cause))` when it cannot
        decide. The caller of a failed rule gets 503 and no fact of a run. An error that the rule raises is a defect: it goes
        to the server, and the caller gets nothing. A rule that gives `VIEW` must read a credential that another site cannot send (a cookie, a token); a rule that reads none must check
        `headers['host']`, as `open_to_every_caller` does."""
        return WebAccess(_CheckedByRule(_rule_of(rule)))

    @staticmethod
    def open_to_every_caller(*, hosts: Sequence[str]) -> WebAccess:
        """Each caller that reaches the server reads every run, and gives commands with `allow_commands=True`: for a
        server that checks its callers itself, or that only trusted callers reach. `hosts`: the names under which the
        page is served, such as `localhost`, with no port; a request to another host gets 421."""
        return WebAccess(_OpenToEveryCaller(_host_list(hosts)))


@final
@dataclass(frozen=True, slots=True)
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
@dataclass(frozen=True, slots=True)
class NoStepReached:
    """(`ReplayCouldNotTestGroup.step`) The replay stopped before it reached any step."""


@final
@dataclass(frozen=True, slots=True)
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
@dataclass(frozen=True, slots=True)
class ReplayReport:
    """`tested` live runs were replayed; `not_tested` exceeded `max_runs`; `could_not_test` lists runs that were within `max_runs` but could not be replayed (a run counted there is in neither `tested` nor `not_tested`). The outcome of `replay_test` says which case holds.
    """

    tested: int
    not_tested: int
    could_not_test: tuple[ReplayCouldNotTestGroup, ...]


@final
@dataclass(frozen=True, slots=True)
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
@dataclass(frozen=True, slots=True)
class WorkerStopped:
    cause: WorkerStopCause
    stopped_at: datetime


@final
@dataclass(frozen=True, slots=True)
class NeverConnected:
    """The app made no call that needs the database, so there was no connection to close."""


@final
@dataclass(frozen=True, slots=True)
class AlreadyClosed:
    """The app was closed before."""


@final
@dataclass(frozen=True, slots=True)
class Closed:
    """The connections are closed. Every call in flight that writes ended before."""


@final
@dataclass(frozen=True, slots=True)
class ClosedWithWritesUnfinished:
    """The connections are closed, and `unfinished` calls that write did not end within 5 seconds. Nobody knows whether they
    committed: read the state of their runs before you make them again. The app logs this as a warning."""

    unfinished: int


type CloseOutcome = NeverConnected | AlreadyClosed | Closed | ClosedWithWritesUnfinished
"""What `app.close()` found. A close that comes while another one runs waits for the end of that one and gives the same answer."""


def decode_close_outcome(raw: tuple[str, int | None]) -> CloseOutcome:
    """The answer of the native close: its kind, and the count of the unfinished writes for the last kind."""
    match raw:
        case ('NEVER_CONNECTED', None):
            return NeverConnected()
        case ('ALREADY_CLOSED', None):
            return AlreadyClosed()
        case ('CLOSED', None):
            return Closed()
        case ('CLOSED_WITH_WRITES_UNFINISHED', int(unfinished)):
            return ClosedWithWritesUnfinished(unfinished=unfinished)
        case _:
            raise PerennialDefect('app.close', f'core fact broken: the core answered the close with {raw!r}')


# SAFETY: `raw` is the answer dict of the native serve call; the function reads only the keys the core sets for `ok`.
def decode_serve_outcome(
    raw: dict[str, object],
) -> Ok[WorkerStopped] | Err[InvalidCall[ServeInvalid] | DeployError[ServeDeploy] | TransientError[ServeTransient]]:
    ok = required_field(raw, 'ok', 'app.serve')
    if not isinstance(ok, bool):
        raise PerennialDefect('app.serve', f'core fact broken: the serve answer ok is {ok!r}, not a bool')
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




# The calls of the app are written by tools/gen_app_calls.py in perennial/_app_calls.py; the names are public here.
from perennial._app_calls import (  # noqa: E402
    AsyncCallerTransaction as AsyncCallerTransaction,
    AsyncCallsAfterCommit as AsyncCallsAfterCommit,
    AsyncCallsNow as AsyncCallsNow,
    AsyncFeed as AsyncFeed,
    AsyncPerennial as AsyncPerennial,
    AsyncLimits as AsyncLimits,
    AsyncNoWaitApp as AsyncNoWaitApp,
    AsyncOps as AsyncOps,
    AsyncOutboxCallsAfterCommit as AsyncOutboxCallsAfterCommit,
    AsyncOutboxTransaction as AsyncOutboxTransaction,
    AsyncQueues as AsyncQueues,
    AsyncTasks as AsyncTasks,
    AsyncSchedules as AsyncSchedules,
)
