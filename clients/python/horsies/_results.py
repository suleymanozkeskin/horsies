"""Results, defects, and all closed refusal classes of horsies 0.9.0."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Literal, Never, cast, final

import horsies._core as _core
from horsies._catalog.catalog import (
    CallName as CallName,
    RefusalCode as RefusalCode,
    RetryCondition as RetryCondition,
    RunEndKind as RunEndKind,
)
from horsies._runs import (
    EncodedValue,
    FeedPosition,
    QuarantineId,
    TaskRunId,
    TaskRunStateCode,
    WorkflowRunId,
    WorkflowRunStateCode,
)


class HorsiesDefect(Exception):
    """A programmer defect or unrecoverable failure; raises immediately and is never returned in a refusal union."""

    subject: str
    cause: str

    def __init__(self, subject: str, cause: str) -> None:
        self.subject = subject
        self.cause = cause
        super().__init__(f'{subject}: {cause}')


@final
class Ok[T]:
    """The call succeeded. `value` is its success value."""

    __match_args__ = ('value',)
    __slots__ = ('_value',)
    _value: T

    def __init__(self, value: T) -> None:
        self._value = value

    @property
    def value(self) -> T:
        return self._value

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Ok):
            return False
        other_ok = cast('Ok[object]', other)
        return bool(self._value == other_ok._value)

    def __repr__(self) -> str:
        return f'Ok({self._value!r})'


@final
class Err[E]:
    """Used only as a return value from a task or durable function body to end with a declared error."""

    __match_args__ = ('error',)
    __slots__ = ('_error',)
    _error: E

    def __init__(self, error: E) -> None:
        self._error = error

    @property
    def error(self) -> E:
        return self._error

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Err):
            return False
        other_err = cast('Err[object]', other)
        return bool(self._error == other_err._error)

    def __repr__(self) -> str:
        return f'Err({self._error!r})'


type TaskResult[T, E = Never] = Ok[T] | Err[E]


type _TransientCode = Literal[
    RefusalCode.DATABASE_UNREACHABLE,
    RefusalCode.DATABASE_CONNECTION_LOST,
    RefusalCode.DATABASE_POOL_WAIT_TIMED_OUT,
    RefusalCode.DATABASE_CONNECTION_LIMIT_REACHED,
    RefusalCode.DATABASE_SERVER_RESOURCES_EXHAUSTED,
    RefusalCode.DATABASE_SERVER_OUT_OF_MEMORY,
    RefusalCode.DATABASE_TRANSACTION_CONFLICT,
    RefusalCode.DATABASE_TRANSACTION_ROLLED_BACK,
    RefusalCode.DATABASE_LOCK_WAIT_TIMED_OUT,
    RefusalCode.DATABASE_STATEMENT_TIMED_OUT,
    RefusalCode.DATABASE_SERVER_UNAVAILABLE,
    RefusalCode.DATABASE_STATEMENT_COMPLETION_UNKNOWN,
    RefusalCode.ID_RANGE_NOT_OPEN,
    RefusalCode.KEY_MOVED_DURING_CALL,
    RefusalCode.APP_DATABASE_UNREACHABLE,
]
type _DeployCode = Literal[
    RefusalCode.DATABASE_SERVER_DISK_FULL,
    RefusalCode.DATABASE_AUTHENTICATION_REFUSED,
    RefusalCode.DATABASE_PERMISSION_DENIED,
    RefusalCode.DATABASE_SCHEMA_OBJECT_MISSING,
    RefusalCode.DATABASE_SCHEMA_NEWER_THAN_CLIENT,
    RefusalCode.DATABASE_SCHEMA_OLDER_THAN_CLIENT,
    RefusalCode.DATABASE_SCHEMA_NOT_OWN_CHAIN,
    RefusalCode.DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT,
    RefusalCode.DATABASE_OF_OTHER_CLIENT_FAMILY,
    RefusalCode.DATABASE_READ_ONLY,
    RefusalCode.DATABASE_CONFIGURATION_LIMIT_REACHED,
    RefusalCode.DATABASE_DROPPED,
    RefusalCode.NAME_NEVER_REGISTERED,
    RefusalCode.TASK_NOT_REGISTERED,
    RefusalCode.WORKFLOW_VERSION_NOT_REGISTERED,
    RefusalCode.QUEUE_NOT_REGISTERED,
    RefusalCode.QUEUE_NOT_SERVED_FOR_TASK_MODE,
    RefusalCode.RETENTION_CLASS_NOT_REGISTERED,
    RefusalCode.RUN_LIMIT_NOT_REGISTERED,
    RefusalCode.RUN_LIMIT_OF_DEFINITION_DIFFERS,
    RefusalCode.SCHEDULE_NOT_REGISTERED,
    RefusalCode.SCHEDULE_TARGET_NOT_REGISTERED,
    RefusalCode.CLUSTER_SETTINGS_NOT_REGISTERED,
    RefusalCode.SENDS_AND_STARTS_TURNED_OFF,
    RefusalCode.CLIENT_CLOCK_SKEW_TOO_LARGE,
    RefusalCode.VALUE_OVER_REGISTERED_LIMIT,
    RefusalCode.BATCH_TOO_LARGE,
    RefusalCode.CALLER_CONNECTION_OTHER_DATABASE,
    RefusalCode.APP_DATABASE_READ_REFUSED,
    RefusalCode.RUN_VALUE_UNREADABLE,
    RefusalCode.RUN_ERROR_CODE_UNKNOWN,
    RefusalCode.VALUE_CODEC_REFUSED,
    RefusalCode.END_HOOK_TARGET_MAXIMUM_REACHED,
    RefusalCode.DATABASE_CONNECTION_SETTINGS_UNREADABLE,
    RefusalCode.RUN_LIMIT_DEFINITION_CONFLICT,
    RefusalCode.TASK_RUN_LIMIT_CONFLICT,
    RefusalCode.WORKFLOW_FORM_CONFLICT,
    RefusalCode.VERSION_DEFINITION_CONFLICT,
    RefusalCode.SCHEDULE_NAME_OWNED_BY_DATA,
    RefusalCode.WORKER_HOST_NAME_INVALID,
    RefusalCode.REGISTRY_ID_RANGE_EXHAUSTED,
    RefusalCode.WORKER_PLACEMENT_NOT_ON_LINUX,
    RefusalCode.WORKER_ALLOWED_CPUS_UNREADABLE,
    RefusalCode.WORKER_TOO_FEW_CORES_FOR_OWN_CORE,
    RefusalCode.WORKER_CPU_TOPOLOGY_UNREADABLE,
    RefusalCode.WORKER_THREADS_UNLISTED,
    RefusalCode.WORKER_THREADS_ABOVE_MAXIMUM,
    RefusalCode.WORKER_THREAD_CPUS_REFUSED,
    RefusalCode.CHILD_START_HOOK_FAILED,
    RefusalCode.CHILD_BOOT_ATTEMPTS_EXHAUSTED,
    RefusalCode.CHILD_SLOT_DEFECTS_REPEATED,
    RefusalCode.CHILD_BASELINE_OVER_LIMIT,
    RefusalCode.SESSION_URL_KEEPS_NO_SESSION_STATE,
    RefusalCode.APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED,
    RefusalCode.LISTENER_SUBSCRIPTION_LIMIT_REACHED,
]

type _CallerStatementCause = (
    _TransientCode | _DeployCode | Literal[RefusalCode.TRANSACTION_ALREADY_ABORTED]
)
type _InvalidCallCode = Literal[
    RefusalCode.INPUT_REFUSED,
    RefusalCode.PAYLOAD_REFUSED,
    RefusalCode.VALUE_TOO_LARGE,
    RefusalCode.DEADLINE_NOT_AFTER_DUE_TIME,
    RefusalCode.DUE_TIME_OVER_MAXIMUM,
    RefusalCode.COUNT_OUT_OF_RANGE,
    RefusalCode.TEXT_SIZE_OUT_OF_RANGE,
    RefusalCode.DURATION_OUT_OF_RANGE,
    RefusalCode.BYTE_SIZE_OUT_OF_RANGE,
    RefusalCode.TIME_ZONE_MISSING,
    RefusalCode.NAME_INVALID,
    RefusalCode.TEXT_FORM_MALFORMED,
    RefusalCode.TEXT_OF_ANOTHER_KIND,
    RefusalCode.TEXT_FROM_NEWER_FORMAT,
    RefusalCode.TEXT_OF_ANOTHER_DEFINITION,
    RefusalCode.SIGNAL_NOT_DECLARED,
    RefusalCode.PUBLISHED_VALUE_NOT_DECLARED,
    RefusalCode.CALLER_TRANSACTION_NOT_OPEN,
    RefusalCode.NOT_A_FIRE_TIME_OF_PATTERN,
    RefusalCode.WORKER_CONFIG_MISSING,
    RefusalCode.TEST_DATABASE_IS_PRODUCTION,
    RefusalCode.TEST_DATABASE_IN_USE,
    RefusalCode.FEED_START_POSITION_OUT_OF_RANGE,
    RefusalCode.DURATION_OVER_MAXIMUM,
    RefusalCode.TIME_ZONE_PRESENT,
    RefusalCode.TEXT_OF_ANOTHER_LIST,
    RefusalCode.STEP_OF_ANOTHER_DEFINITION,
    RefusalCode.NODE_ID_ON_DURABLE_FUNCTION_RUN,
    RefusalCode.NO_NODE_NAMED,
    RefusalCode.GRAPH_BUILD_REFUSED,
    RefusalCode.APP_DATABASE_NOT_IN_CONFIG,
    RefusalCode.CURSOR_OF_ANOTHER_LIST,
    RefusalCode.KEY_REPEATED_IN_BATCH,
    RefusalCode.BATCH_ITEM_OF_ANOTHER_DEFINITION,
    RefusalCode.CALL_OF_ANOTHER_DATABASE,
    RefusalCode.RUN_LIMIT_HAS_NO_KEY_FIELD,
    RefusalCode.RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN,
    RefusalCode.STEP_NOT_IN_SEGMENT,
    RefusalCode.RUN_LIMIT_KEY_MISSING,
    RefusalCode.ERROR_CODE_TEXT_INVALID,
    RefusalCode.END_HOOK_TARGET_NOT_QUEUED_TASK,
    RefusalCode.RUN_LIMIT_KEY_ON_END_HOOK_TARGET,
    RefusalCode.WAIT_NEEDS_UNTIL,
    RefusalCode.WAIT_ALL_SIGNAL_NOT_EARLY,
    RefusalCode.TIME_BEFORE_MINIMUM,
]


class NameKind(Enum):
    TASK = 'TASK'
    WORKFLOW = 'WORKFLOW'
    SCHEDULE = 'SCHEDULE'
    QUEUE = 'QUEUE'
    RUN_LIMIT = 'RUN_LIMIT'


@final
@dataclass(frozen=True)
class NamedTarget:
    """A target named by its registered name (a task, workflow, schedule, queue, or run limit)."""

    kind: NameKind
    name: str


@final
@dataclass(frozen=True)
class SchemaVersions:
    """Schema versions carried as the refusal target on schema refusals (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`, `DATABASE_SCHEMA_OLDER_THAN_CLIENT`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`)."""

    found: int
    build: int
    oldest_served: int | None


@final
@dataclass(frozen=True)
class RefusalSubject:
    """What was refused: the call and its target (`None` when the call names no target)."""

    call: CallName
    target: TaskRunId | WorkflowRunId | NamedTarget | SchemaVersions | None


class StepEndKind(Enum):
    """How a workflow step ended, as its step end hook sees it."""

    COMPLETED = 'COMPLETED'
    FAILED = 'FAILED'
    CANCELLED = 'CANCELLED'
    DEADLINE_PASSED = 'DEADLINE_PASSED'
    CHILD_RELEASED = 'CHILD_RELEASED'


class Refusal:
    """Base class of every refusal (subclassed only by horsies). `case Refusal() as err:` matches any refusal."""

    __slots__ = ('_code', '_retry', '_subject', '_detail')
    _code: RefusalCode
    _retry: RetryCondition
    _subject: RefusalSubject
    _detail: str

    def __init__(
        self,
        *,
        code: RefusalCode,
        retry: RetryCondition,
        subject: RefusalSubject,
        detail: str,
    ) -> None:
        self._code = code
        self._retry = retry
        self._subject = subject
        self._detail = detail

    @property
    def code(self) -> RefusalCode:
        return self._code

    @property
    def retry(self) -> RetryCondition:
        return self._retry

    @property
    def subject(self) -> RefusalSubject:
        return self._subject

    @property
    def detail(self) -> str:
        return self._detail

    def __repr__(self) -> str:
        return f'{type(self).__name__}(code={self._code.value!r}, detail={self._detail!r})'


class _RetryAfterCallChange(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_CALL_CHANGE]:
        return RetryCondition.AFTER_CALL_CHANGE


class _RetryNever(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.NEVER]:
        return RetryCondition.NEVER


class _RetryAfterTargetStateChange(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_TARGET_STATE_CHANGE]:
        return RetryCondition.AFTER_TARGET_STATE_CHANGE


class _RetryAfterDeploymentChange(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_DEPLOYMENT_CHANGE]:
        return RetryCondition.AFTER_DEPLOYMENT_CHANGE


class _RetryOnlyAsRepeat(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.ONLY_AS_REPEAT]:
        return RetryCondition.ONLY_AS_REPEAT


class _RetrySameCallAgain(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.SAME_CALL_AGAIN]:
        return RetryCondition.SAME_CALL_AGAIN


class _RetryReconcileByIds(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.RECONCILE_BY_IDS]:
        return RetryCondition.RECONCILE_BY_IDS


class _RetryAfterCallerTransactionRestart(Refusal):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_CALLER_TRANSACTION_RESTART]:
        return RetryCondition.AFTER_CALLER_TRANSACTION_RESTART


@final
class TransientError(Refusal):
    """The database could not serve the call. Nothing was written; the same call later can succeed."""

    __slots__ = ()

    def __init__(self, *, code: _TransientCode, subject: RefusalSubject, detail: str) -> None:
        super().__init__(code=code, retry=RetryCondition.LATER, subject=subject, detail=detail)

    @property
    def code(self) -> _TransientCode:
        return cast(_TransientCode, self._code)

    @property
    def retry(self) -> Literal[RetryCondition.LATER]:
        return RetryCondition.LATER


@final
class DeployError(Refusal):
    """The call is valid, but the deployment is not ready."""

    __slots__ = ()

    def __init__(self, *, code: _DeployCode, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=code, retry=RetryCondition.AFTER_DEPLOYMENT_CHANGE, subject=subject, detail=detail
        )

    @property
    def code(self) -> _DeployCode:
        return cast(_DeployCode, self._code)

    @property
    def retry(self) -> Literal[RetryCondition.AFTER_DEPLOYMENT_CHANGE]:
        return RetryCondition.AFTER_DEPLOYMENT_CHANGE


@final
class InvalidCall(Refusal):
    """A call argument failed boundary validation."""

    __slots__ = ('_field',)
    _field: str

    def __init__(
        self,
        *,
        code: _InvalidCallCode,
        field: str,
        subject: RefusalSubject,
        detail: str,
    ) -> None:
        super().__init__(code=code, retry=RetryCondition.AFTER_CALL_CHANGE, subject=subject, detail=detail)
        self._field = field

    @property
    def code(self) -> _InvalidCallCode:
        return cast(_InvalidCallCode, self._code)

    @property
    def retry(self) -> Literal[RetryCondition.AFTER_CALL_CHANGE]:
        return RetryCondition.AFTER_CALL_CHANGE

    @property
    def field(self) -> str:
        return self._field


@final
class KeyConflict(_RetryAfterCallChange):
    """The idempotency key names a run made from another request."""

    __match_args__ = ('existing',)
    __slots__ = ('_existing',)
    _existing: TaskRunId | WorkflowRunId

    def __init__(
        self, *, existing: TaskRunId | WorkflowRunId, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.KEY_CONFLICT,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._existing = existing

    @property
    def existing(self) -> TaskRunId | WorkflowRunId:
        return self._existing

    @property
    def code(self) -> Literal[RefusalCode.KEY_CONFLICT]:
        return RefusalCode.KEY_CONFLICT


@final
class RunOfAnotherDefinition(_RetryAfterCallChange):
    """A typed ref names a run of another definition (`found`)."""

    __slots__ = ('_found',)
    _found: NamedTarget

    def __init__(self, *, found: NamedTarget, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.RUN_OF_ANOTHER_DEFINITION,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._found = found

    @property
    def found(self) -> NamedTarget:
        return self._found

    @property
    def code(self) -> Literal[RefusalCode.RUN_OF_ANOTHER_DEFINITION]:
        return RefusalCode.RUN_OF_ANOTHER_DEFINITION


@final
class TaskRunIsStepOfWorkflowRun(_RetryAfterCallChange):
    """(`cancel` of a task run) The task run is a step of `workflow_run`."""

    __slots__ = ('_workflow_run',)
    _workflow_run: WorkflowRunId

    def __init__(self, *, workflow_run: WorkflowRunId, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.TASK_RUN_IS_STEP_OF_WORKFLOW_RUN,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._workflow_run = workflow_run

    @property
    def workflow_run(self) -> WorkflowRunId:
        return self._workflow_run

    @property
    def code(self) -> Literal[RefusalCode.TASK_RUN_IS_STEP_OF_WORKFLOW_RUN]:
        return RefusalCode.TASK_RUN_IS_STEP_OF_WORKFLOW_RUN


@final
class GraphRunRefusesEndRequest(_RetryAfterCallChange):
    """(`request_end`) A graph run takes no end request."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.GRAPH_RUN_REFUSES_END_REQUEST,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.GRAPH_RUN_REFUSES_END_REQUEST]:
        return RefusalCode.GRAPH_RUN_REFUSES_END_REQUEST


@final
class SignalDedupKeyConflict(_RetryAfterCallChange):
    """The run already holds a signal with this dedup key and a different payload (`first_sent_at`)."""

    __slots__ = ('_first_sent_at',)
    _first_sent_at: datetime

    def __init__(self, *, first_sent_at: datetime, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.SIGNAL_DEDUP_KEY_CONFLICT,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._first_sent_at = first_sent_at

    @property
    def first_sent_at(self) -> datetime:
        return self._first_sent_at

    @property
    def code(self) -> Literal[RefusalCode.SIGNAL_DEDUP_KEY_CONFLICT]:
        return RefusalCode.SIGNAL_DEDUP_KEY_CONFLICT


@final
class ScheduleNameTaken(_RetryAfterCallChange):
    """A schedule with this name already exists (owned by code or data)."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.SCHEDULE_NAME_TAKEN,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.SCHEDULE_NAME_TAKEN]:
        return RefusalCode.SCHEDULE_NAME_TAKEN


@final
class RunNotFound(_RetryNever):
    """No run has this id, and its time-bounded id window is closed for new writes."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.RUN_NOT_FOUND, retry=RetryCondition.NEVER, subject=subject, detail=detail
        )

    @property
    def code(self) -> Literal[RefusalCode.RUN_NOT_FOUND]:
        return RefusalCode.RUN_NOT_FOUND


@final
class RunDroppedByRetention(_RetryNever):
    """The id's time-bounded window was dropped by retention."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.RUN_DROPPED_BY_RETENTION,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.RUN_DROPPED_BY_RETENTION]:
        return RefusalCode.RUN_DROPPED_BY_RETENTION


@final
class RunAlreadyEnded(_RetryNever):
    """The run has already ended (`end`, `ended_at`)."""

    __slots__ = ('_end', '_ended_at')
    _end: RunEndKind
    _ended_at: datetime

    def __init__(
        self, *, end: RunEndKind, ended_at: datetime, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.RUN_ALREADY_ENDED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )
        self._end = end
        self._ended_at = ended_at

    @property
    def end(self) -> RunEndKind:
        return self._end

    @property
    def ended_at(self) -> datetime:
        return self._ended_at

    @property
    def code(self) -> Literal[RefusalCode.RUN_ALREADY_ENDED]:
        return RefusalCode.RUN_ALREADY_ENDED


@final
class SignalRefusedWorkflowRunEnding(_RetryNever):
    """The workflow run is ending and will never read this signal."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDING,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDING]:
        return RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDING


@final
class SignalRefusedWorkflowRunEnded(_RetryNever):
    """The workflow run has ended."""

    __slots__ = ('_run_key',)
    _run_key: str | ValueErased | None

    def __init__(
        self, *, run_key: str | ValueErased | None, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )
        self._run_key = run_key

    @property
    def run_key(self) -> str | ValueErased | None:
        return self._run_key

    @property
    def code(self) -> Literal[RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDED]:
        return RefusalCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDED


@final
class AttemptLostClaim(_RetryNever):
    """This attempt no longer holds its task run."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.ATTEMPT_LOST_CLAIM,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.ATTEMPT_LOST_CLAIM]:
        return RefusalCode.ATTEMPT_LOST_CLAIM


@final
class OutputAfterLimit(_RetryNever):
    """The attempt's live output reached its storage bound."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.OUTPUT_AFTER_LIMIT,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.OUTPUT_AFTER_LIMIT]:
        return RefusalCode.OUTPUT_AFTER_LIMIT


@final
class InlineStepHasNoOutput(_RetryNever):
    """The task body runs as an inline step of a workflow wake-up, which has no live output."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.INLINE_STEP_HAS_NO_OUTPUT,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.INLINE_STEP_HAS_NO_OUTPUT]:
        return RefusalCode.INLINE_STEP_HAS_NO_OUTPUT


@final
class SignalAlreadyReplied(_RetryNever):
    """(`ctx.reply`) The signal already has a reply (`replied_at`)."""

    __slots__ = ('_replied_at',)
    _replied_at: datetime

    def __init__(self, *, replied_at: datetime, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.SIGNAL_ALREADY_REPLIED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )
        self._replied_at = replied_at

    @property
    def replied_at(self) -> datetime:
        return self._replied_at

    @property
    def code(self) -> Literal[RefusalCode.SIGNAL_ALREADY_REPLIED]:
        return RefusalCode.SIGNAL_ALREADY_REPLIED


@final
class ScheduleWasRemoved(_RetryNever):
    """The schedule was removed and will never fire again."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.SCHEDULE_WAS_REMOVED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.SCHEDULE_WAS_REMOVED]:
        return RefusalCode.SCHEDULE_WAS_REMOVED


@final
class RepeatRefusedFirstCallNotCommitted(_RetryNever):
    """`app.repeat` found no record of the first call and its id window is closed."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED]:
        return RefusalCode.REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED


@final
class RunLimitFull(_RetryAfterTargetStateChange):
    """The run's limit key has no free place and the limit uses `WhenFull.REFUSE`."""

    __slots__ = ('_limit', '_max_open')
    _limit: str
    _max_open: int

    def __init__(
        self, *, limit: str, max_open: int, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.RUN_LIMIT_FULL,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._limit = limit
        self._max_open = max_open

    @property
    def limit(self) -> str:
        return self._limit

    @property
    def max_open(self) -> int:
        return self._max_open

    @property
    def code(self) -> Literal[RefusalCode.RUN_LIMIT_FULL]:
        return RefusalCode.RUN_LIMIT_FULL


@final
class RunNotFoundMayStillCommit(_RetryAfterTargetStateChange):
    """No run has this id yet, and its time-bounded id window is still open."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.RUN_NOT_FOUND_MAY_STILL_COMMIT,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.RUN_NOT_FOUND_MAY_STILL_COMMIT]:
        return RefusalCode.RUN_NOT_FOUND_MAY_STILL_COMMIT


@final
class CommandNotAllowedInState(_RetryAfterTargetStateChange):
    """The run's current `state` does not allow the command."""

    __slots__ = ('_state',)
    _state: TaskRunStateCode | WorkflowRunStateCode

    def __init__(
        self,
        *,
        state: TaskRunStateCode | WorkflowRunStateCode,
        subject: RefusalSubject,
        detail: str,
    ) -> None:
        super().__init__(
            code=RefusalCode.COMMAND_NOT_ALLOWED_IN_STATE,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._state = state

    @property
    def state(self) -> TaskRunStateCode | WorkflowRunStateCode:
        return self._state

    @property
    def code(self) -> Literal[RefusalCode.COMMAND_NOT_ALLOWED_IN_STATE]:
        return RefusalCode.COMMAND_NOT_ALLOWED_IN_STATE


@final
class CancelRefusedTaskRunning(_RetryAfterTargetStateChange):
    """The task body is running and `scope` is `CancelScope.ONLY_IF_NOT_RUNNING`."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.CANCEL_REFUSED_TASK_RUNNING,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.CANCEL_REFUSED_TASK_RUNNING]:
        return RefusalCode.CANCEL_REFUSED_TASK_RUNNING


@final
class SignalBufferFull(_RetryAfterTargetStateChange):
    """The run's buffer for this signal name holds `buffer_limit` signals."""

    __slots__ = ('_buffer_limit',)
    _buffer_limit: int

    def __init__(self, *, buffer_limit: int, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.SIGNAL_BUFFER_FULL,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._buffer_limit = buffer_limit

    @property
    def buffer_limit(self) -> int:
        return self._buffer_limit

    @property
    def code(self) -> Literal[RefusalCode.SIGNAL_BUFFER_FULL]:
        return RefusalCode.SIGNAL_BUFFER_FULL


@final
class StepLimitReached(_RetryAfterCallChange):
    """(test runtime) `run_until_idle` ran `steps` steps and work is still due."""

    __slots__ = ('_steps',)
    _steps: int

    def __init__(self, *, steps: int, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.STEP_LIMIT_REACHED,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._steps = steps

    @property
    def steps(self) -> int:
        return self._steps

    @property
    def code(self) -> Literal[RefusalCode.STEP_LIMIT_REACHED]:
        return RefusalCode.STEP_LIMIT_REACHED


@final
class ApplyRefused(_RetryAfterDeploymentChange):
    """(`call_answer`) The caller's transaction committed the deferred call, and applying it was refused."""

    __slots__ = ('_cause',)
    _cause: DeployError | InvalidCall

    def __init__(
        self, *, cause: DeployError | InvalidCall, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.APPLY_REFUSED,
            retry=RetryCondition.AFTER_DEPLOYMENT_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._cause = cause

    @property
    def cause(self) -> DeployError | InvalidCall:
        return self._cause

    @property
    def code(self) -> Literal[RefusalCode.APPLY_REFUSED]:
        return RefusalCode.APPLY_REFUSED


@final
class OutcomeUnknown[S = EncodedValue, R = Refusal](_RetryOnlyAsRepeat):
    """The reply was lost after the commit may have happened. Repair with `app.repeat(it)`."""

    __slots__ = ('_new_runs', '_text', '_decoder')
    _new_runs: tuple[TaskRunId | WorkflowRunId, ...]
    _text: str
    _decoder: Callable[[object], S] | None

    def __init__(
        self,
        *,
        new_runs: tuple[TaskRunId | WorkflowRunId, ...],
        text: str,
        subject: RefusalSubject,
        detail: str,
        decoder: Callable[[object], S] | None = None,
    ) -> None:
        super().__init__(
            code=RefusalCode.OUTCOME_UNKNOWN,
            retry=RetryCondition.ONLY_AS_REPEAT,
            subject=subject,
            detail=detail,
        )
        self._new_runs = new_runs
        self._text = text
        self._decoder = decoder

    @property
    def code(self) -> Literal[RefusalCode.OUTCOME_UNKNOWN]:
        return RefusalCode.OUTCOME_UNKNOWN

    @property
    def new_runs(self) -> tuple[TaskRunId | WorkflowRunId, ...]:
        return self._new_runs

    def to_text(self) -> str:
        return self._text

    @staticmethod
    def parse(text: str) -> Ok[OutcomeUnknown[EncodedValue, Refusal]] | InvalidCall:
        """Parses any stored lost reply (returns `EncodedValue` on repeat)."""
        try:
            _core.lost_call_subtag(text)
        except ValueError as err:
            msg = str(err)
            code_text, _, detail = msg.partition('|')
            if not detail:
                code_text = RefusalCode.TEXT_FORM_MALFORMED.value
                detail = msg
            try:
                parsed_code = RefusalCode(code_text)
            except ValueError:
                parsed_code = RefusalCode.TEXT_FORM_MALFORMED
            return InvalidCall(
                code=cast(_InvalidCallCode, parsed_code),
                field='text',
                subject=RefusalSubject(call=CallName.PARSE, target=None),
                detail=detail,
            )
        return Ok(
            OutcomeUnknown(
                new_runs=(),
                text=text,
                subject=RefusalSubject(call=CallName.PARSE, target=None),
                detail='parsed lost call text',
                decoder=None,
            )
        )

    def _repair_types(self) -> tuple[S, R]:
        raise HorsiesDefect('OutcomeUnknown._repair_types', 'type-check marker only')


@final
class OutcomeUnknownCallAgain(_RetrySameCallAgain):
    """The reply was lost after the commit may have happened on an idempotent value-setting or feed call."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.OUTCOME_UNKNOWN_CALL_AGAIN,
            retry=RetryCondition.SAME_CALL_AGAIN,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.OUTCOME_UNKNOWN_CALL_AGAIN]:
        return RefusalCode.OUTCOME_UNKNOWN_CALL_AGAIN


@final
class OutcomeUnknowable(_RetryReconcileByIds):
    """Retention removed the repeat/call-answer record, so commit status cannot be determined."""

    __slots__ = ('_run_ids',)
    _run_ids: tuple[TaskRunId | WorkflowRunId, ...]

    def __init__(
        self,
        *,
        run_ids: tuple[TaskRunId | WorkflowRunId, ...],
        subject: RefusalSubject,
        detail: str,
    ) -> None:
        super().__init__(
            code=RefusalCode.OUTCOME_UNKNOWABLE,
            retry=RetryCondition.RECONCILE_BY_IDS,
            subject=subject,
            detail=detail,
        )
        self._run_ids = run_ids

    @property
    def run_ids(self) -> tuple[TaskRunId | WorkflowRunId, ...]:
        return self._run_ids

    @property
    def code(self) -> Literal[RefusalCode.OUTCOME_UNKNOWABLE]:
        return RefusalCode.OUTCOME_UNKNOWABLE


@final
class CallerTransactionFailed(_RetryAfterCallerTransactionRestart):
    """A statement failed on the caller's connection, aborting the caller's transaction."""

    __slots__ = ('_cause',)
    _cause: _CallerStatementCause

    def __init__(
        self, *, cause: _CallerStatementCause, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.CALLER_TRANSACTION_FAILED,
            retry=RetryCondition.AFTER_CALLER_TRANSACTION_RESTART,
            subject=subject,
            detail=detail,
        )
        self._cause = cause

    @property
    def cause(self) -> _CallerStatementCause:
        return self._cause

    @property
    def code(self) -> Literal[RefusalCode.CALLER_TRANSACTION_FAILED]:
        return RefusalCode.CALLER_TRANSACTION_FAILED


@final
class RerunSourceIsChild(_RetryAfterCallChange):
    """(`rerun`) The source is a child workflow run; rerun its `root` instead."""

    __slots__ = ('_root',)
    _root: WorkflowRunId

    def __init__(self, *, root: WorkflowRunId, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.RERUN_SOURCE_IS_CHILD,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._root = root

    @property
    def root(self) -> WorkflowRunId:
        return self._root

    @property
    def code(self) -> Literal[RefusalCode.RERUN_SOURCE_IS_CHILD]:
        return RefusalCode.RERUN_SOURCE_IS_CHILD


@final
class TokenOfAnotherRun(_RetryAfterCallChange):
    """The `ChangeToken` belongs to a different run than the target run."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.TOKEN_OF_ANOTHER_RUN,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.TOKEN_OF_ANOTHER_RUN]:
        return RefusalCode.TOKEN_OF_ANOTHER_RUN


@final
class WaitTargetRunsInsideWakeUp(_RetryAfterCallChange):
    """(`ChangeOf`) The target task run is an inline or database step that runs inside a wake-up."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.WAIT_TARGET_RUNS_INSIDE_WAKE_UP,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.WAIT_TARGET_RUNS_INSIDE_WAKE_UP]:
        return RefusalCode.WAIT_TARGET_RUNS_INSIDE_WAKE_UP


@final
class CommandOnOwnRun(_RetryAfterCallChange):
    """A run cannot command itself; return or end directly from its body."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.COMMAND_ON_OWN_RUN,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.COMMAND_ON_OWN_RUN]:
        return RefusalCode.COMMAND_ON_OWN_RUN


@final
class NewSegmentWithOpenSteps(_RetryAfterCallChange):
    """(`new_segment`) `open_steps` steps or children are still open."""

    __slots__ = ('_open_steps',)
    _open_steps: int

    def __init__(self, *, open_steps: int, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.NEW_SEGMENT_WITH_OPEN_STEPS,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._open_steps = open_steps

    @property
    def open_steps(self) -> int:
        return self._open_steps

    @property
    def code(self) -> Literal[RefusalCode.NEW_SEGMENT_WITH_OPEN_STEPS]:
        return RefusalCode.NEW_SEGMENT_WITH_OPEN_STEPS


@final
class VersionMoveOfGraphRun(_RetryAfterCallChange):
    """(`move_to_version`) Graph runs cannot move to another version."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.VERSION_MOVE_OF_GRAPH_RUN,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.VERSION_MOVE_OF_GRAPH_RUN]:
        return RefusalCode.VERSION_MOVE_OF_GRAPH_RUN


@final
class VersionMoveChangesRunLimit(_RetryAfterCallChange):
    """(`move_to_version`) The target version declares a different run limit."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.VERSION_MOVE_CHANGES_RUN_LIMIT,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.VERSION_MOVE_CHANGES_RUN_LIMIT]:
        return RefusalCode.VERSION_MOVE_CHANGES_RUN_LIMIT


@final
class VersionMoveDropsBufferedSignal(_RetryAfterCallChange):
    """(`move_to_version`) The run buffers `signal`, which the target version does not declare."""

    __slots__ = ('_signal',)
    _signal: str

    def __init__(self, *, signal: str, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.VERSION_MOVE_DROPS_BUFFERED_SIGNAL,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._signal = signal

    @property
    def signal(self) -> str:
        return self._signal

    @property
    def code(self) -> Literal[RefusalCode.VERSION_MOVE_DROPS_BUFFERED_SIGNAL]:
        return RefusalCode.VERSION_MOVE_DROPS_BUFFERED_SIGNAL


@final
class FireTimeTakenByAnotherRun(_RetryAfterCallChange):
    """(`schedules.fire`) Another run (`run`) already holds this fire time."""

    __slots__ = ('_run',)
    _run: TaskRunId | WorkflowRunId

    def __init__(
        self, *, run: TaskRunId | WorkflowRunId, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._run = run

    @property
    def run(self) -> TaskRunId | WorkflowRunId:
        return self._run

    @property
    def code(self) -> Literal[RefusalCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN]:
        return RefusalCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN


@final
class FeedPositionAheadOfReader(_RetryAfterCallChange):
    """(`feed.read`) `after` is ahead of the reader's highest acknowledged position."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.FEED_POSITION_AHEAD_OF_READER,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.FEED_POSITION_AHEAD_OF_READER]:
        return RefusalCode.FEED_POSITION_AHEAD_OF_READER


@final
class ScheduleOwnedByCode(_RetryAfterCallChange):
    """(`schedules.change`, `remove`) The schedule is owned by code."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.SCHEDULE_OWNED_BY_CODE,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.SCHEDULE_OWNED_BY_CODE]:
        return RefusalCode.SCHEDULE_OWNED_BY_CODE


@final
class BatchItemRefused(_RetryAfterCallChange):
    """Batch item `item` (0-based) was refused (`cause`), so the batch wrote nothing."""

    __slots__ = ('_item', '_cause')
    _item: int
    _cause: KeyConflict | InvalidCall

    def __init__(
        self, *, item: int, cause: KeyConflict | InvalidCall, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.BATCH_ITEM_REFUSED,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._item = item
        self._cause = cause

    @property
    def item(self) -> int:
        return self._item

    @property
    def cause(self) -> KeyConflict | InvalidCall:
        return self._cause

    @property
    def code(self) -> Literal[RefusalCode.BATCH_ITEM_REFUSED]:
        return RefusalCode.BATCH_ITEM_REFUSED


@final
class BatchItemRunLimitFull(_RetryAfterTargetStateChange):
    """Batch item `item` (0-based) met a full `REFUSE` run limit (`limit`)."""

    __slots__ = ('_item', '_limit')
    _item: int
    _limit: str

    def __init__(self, *, item: int, limit: str, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.BATCH_ITEM_RUN_LIMIT_FULL,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._item = item
        self._limit = limit

    @property
    def item(self) -> int:
        return self._item

    @property
    def limit(self) -> str:
        return self._limit

    @property
    def code(self) -> Literal[RefusalCode.BATCH_ITEM_RUN_LIMIT_FULL]:
        return RefusalCode.BATCH_ITEM_RUN_LIMIT_FULL


@final
class NotQuarantined(_RetryNever):
    """(`unblock`) The run is not currently quarantined."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.NOT_QUARANTINED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.NOT_QUARANTINED]:
        return RefusalCode.NOT_QUARANTINED


@final
class QuarantineNotCurrent(_RetryNever):
    """(`unblock`) The quarantine id is no longer current (`current` is the active id, or `None`)."""

    __slots__ = ('_current',)
    _current: QuarantineId | None

    def __init__(
        self, *, current: QuarantineId | None, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.QUARANTINE_NOT_CURRENT,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )
        self._current = current

    @property
    def current(self) -> QuarantineId | None:
        return self._current

    @property
    def code(self) -> Literal[RefusalCode.QUARANTINE_NOT_CURRENT]:
        return RefusalCode.QUARANTINE_NOT_CURRENT


@final
class RerunRefusedSourceCompleted(_RetryNever):
    """(`rerun`) The source run completed."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.RERUN_REFUSED_SOURCE_COMPLETED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.RERUN_REFUSED_SOURCE_COMPLETED]:
        return RefusalCode.RERUN_REFUSED_SOURCE_COMPLETED


@final
class StepNotInGraph(_RetryNever):
    """The built graph of the run has no node with this id."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.STEP_NOT_IN_GRAPH,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.STEP_NOT_IN_GRAPH]:
        return RefusalCode.STEP_NOT_IN_GRAPH


@final
class FeedGap(_RetryNever):
    """(`feed.read`) Retention dropped unread events below `lowest_position`."""

    __slots__ = ('_lowest_position',)
    _lowest_position: FeedPosition

    def __init__(
        self, *, lowest_position: FeedPosition, subject: RefusalSubject, detail: str
    ) -> None:
        super().__init__(
            code=RefusalCode.FEED_GAP, retry=RetryCondition.NEVER, subject=subject, detail=detail
        )
        self._lowest_position = lowest_position

    @property
    def lowest_position(self) -> FeedPosition:
        return self._lowest_position

    @property
    def code(self) -> Literal[RefusalCode.FEED_GAP]:
        return RefusalCode.FEED_GAP


@final
class IdRangeClosed(_RetryNever):
    """The time-bounded id window for this call is closed for new writes."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.ID_RANGE_CLOSED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.ID_RANGE_CLOSED]:
        return RefusalCode.ID_RANGE_CLOSED


@final
class WorkerNotFound(_RetryNever):
    """No worker has this id."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.WORKER_NOT_FOUND,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.WORKER_NOT_FOUND]:
        return RefusalCode.WORKER_NOT_FOUND


@final
class WorkerAlreadyDeclaredDead(_RetryNever):
    """The worker was already declared dead at `dead_at`."""

    __slots__ = ('_dead_at',)
    _dead_at: datetime

    def __init__(self, *, dead_at: datetime, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.WORKER_ALREADY_DECLARED_DEAD,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )
        self._dead_at = dead_at

    @property
    def dead_at(self) -> datetime:
        return self._dead_at

    @property
    def code(self) -> Literal[RefusalCode.WORKER_ALREADY_DECLARED_DEAD]:
        return RefusalCode.WORKER_ALREADY_DECLARED_DEAD


@final
class ValueErased(_RetryNever):
    """The stored value was erased because its codec key was destroyed."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.VALUE_ERASED,
            retry=RetryCondition.NEVER,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.VALUE_ERASED]:
        return RefusalCode.VALUE_ERASED


@final
class RerunRefusedSourceNotEnded(_RetryAfterTargetStateChange):
    """(`rerun`) The source run has not ended yet."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.RERUN_REFUSED_SOURCE_NOT_ENDED,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.RERUN_REFUSED_SOURCE_NOT_ENDED]:
        return RefusalCode.RERUN_REFUSED_SOURCE_NOT_ENDED


@final
class KeyRunEnding(_RetryAfterTargetStateChange):
    """(`signal_or_start`) The key's `run` is ending."""

    __slots__ = ('_run',)
    _run: WorkflowRunId

    def __init__(self, *, run: WorkflowRunId, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.KEY_RUN_ENDING,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._run = run

    @property
    def run(self) -> WorkflowRunId:
        return self._run

    @property
    def code(self) -> Literal[RefusalCode.KEY_RUN_ENDING]:
        return RefusalCode.KEY_RUN_ENDING


@final
class KeyRunEndedInsideWindow(_RetryAfterTargetStateChange):
    """(`signal_or_start`) The key names `ended_run`; a new run can start after `window_ends_at`."""

    __slots__ = ('_ended_run', '_window_ends_at')
    _ended_run: WorkflowRunId
    _window_ends_at: datetime

    def __init__(
        self,
        *,
        ended_run: WorkflowRunId,
        window_ends_at: datetime,
        subject: RefusalSubject,
        detail: str,
    ) -> None:
        super().__init__(
            code=RefusalCode.KEY_RUN_ENDED_INSIDE_WINDOW,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._ended_run = ended_run
        self._window_ends_at = window_ends_at

    @property
    def ended_run(self) -> WorkflowRunId:
        return self._ended_run

    @property
    def window_ends_at(self) -> datetime:
        return self._window_ends_at

    @property
    def code(self) -> Literal[RefusalCode.KEY_RUN_ENDED_INSIDE_WINDOW]:
        return RefusalCode.KEY_RUN_ENDED_INSIDE_WINDOW


@final
class KeyRunEndedKeyKeptForever(_RetryAfterCallChange):
    """(`signal_or_start`) `Once.forever(key)` keeps the key forever, and the key names `ended_run`."""

    __slots__ = ('_ended_run',)
    _ended_run: WorkflowRunId

    def __init__(self, *, ended_run: WorkflowRunId, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.KEY_RUN_ENDED_KEY_KEPT_FOREVER,
            retry=RetryCondition.AFTER_CALL_CHANGE,
            subject=subject,
            detail=detail,
        )
        self._ended_run = ended_run

    @property
    def ended_run(self) -> WorkflowRunId:
        return self._ended_run

    @property
    def code(self) -> Literal[RefusalCode.KEY_RUN_ENDED_KEY_KEPT_FOREVER]:
        return RefusalCode.KEY_RUN_ENDED_KEY_KEPT_FOREVER


@final
class StepNotRecordedYet(_RetryAfterTargetStateChange):
    """The durable function has not recorded a step with this number yet."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.STEP_NOT_RECORDED_YET,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.STEP_NOT_RECORDED_YET]:
        return RefusalCode.STEP_NOT_RECORDED_YET


@final
class GraphNotBuiltYet(_RetryAfterTargetStateChange):
    """The graph is waiting for its first wake-up to build its nodes."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.GRAPH_NOT_BUILT_YET,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.GRAPH_NOT_BUILT_YET]:
        return RefusalCode.GRAPH_NOT_BUILT_YET


@final
class FeedReaderNotRegistered(_RetryAfterTargetStateChange):
    """No feed reader is registered under this name."""

    __slots__ = ()

    def __init__(self, *, subject: RefusalSubject, detail: str) -> None:
        super().__init__(
            code=RefusalCode.FEED_READER_NOT_REGISTERED,
            retry=RetryCondition.AFTER_TARGET_STATE_CHANGE,
            subject=subject,
            detail=detail,
        )

    @property
    def code(self) -> Literal[RefusalCode.FEED_READER_NOT_REGISTERED]:
        return RefusalCode.FEED_READER_NOT_REGISTERED
