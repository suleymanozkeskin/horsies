# Perennial API v10, Python projection: reasons, their codes, and `reason.retry`.
# A reason says why a call did not happen, or why it may have happened. An outcome is not a reason: no class is a
# base of both. Every reason has `code`, `retry`, `subject` and `detail`; each class narrows `code` and `retry`.
# A coded reason class (TransientError, DeployError, InvalidCall, BuiltInFailure, Cancelled, DeadlinePassed) is
# generic over the exact codes of one call (`_codes.pyi`); alone it takes every code of its catalog.

from dataclasses import dataclass
from datetime import datetime
from enum import Enum, StrEnum
from typing import Literal, final

from ._codes import ApplyRefusedDeploy, ApplyRefusedInvalid
from ._runs import (
    EncodedValue, FeedPosition, QuarantineId, RunEndKind, TaskRunId, TaskRunStateCode, WorkflowRunId, WorkflowRunStateCode,
)

class PerennialDefect(Exception):
    """A defect of the code or an unrecoverable failure: it raises at once and is never a reason. Examples: a second
    `ctx.reply` to one signal, a value over its size limit in a progress write, the app called inside a worker child
    process, a blocking client on an event loop thread, corrupt stored bytes."""
    subject: str
    cause: str

class RetryCondition(StrEnum):
    """What must change before a second try of the same call can work. Closed."""
    # The code catalogs and RetryCondition are StrEnum; every other enum stays a plain Enum, so a closed choice never
    # passes where the API takes text.
    AFTER_CALL_CHANGE = "AFTER_CALL_CHANGE"
    """The same call is refused again. Change the call or its input."""
    NEVER = "NEVER"
    """The target is gone for good, or the run ended. A second try never helps."""
    AFTER_DEPLOYMENT_CHANGE = "AFTER_DEPLOYMENT_CHANGE"
    """The same call can work after a deployment change (registration, grant, schema, setting, build)."""
    LATER = "LATER"
    """Nothing was written. The same call later can work with no other change."""
    AFTER_TARGET_STATE_CHANGE = "AFTER_TARGET_STATE_CHANGE"
    """Nothing was written. The state of the target refuses the call now."""
    ONLY_AS_REPEAT = "ONLY_AS_REPEAT"
    """The write may have happened and the call had no key. Only `app.repeat(maybe)` is safe: it keeps the ids of the
    first call."""
    SAME_CALL_AGAIN = "SAME_CALL_AGAIN"
    """The write may have happened and the call had a key (a key, a dedup key, a feed reader name). The same call again
    is safe."""
    SAME_CALL_READS_THE_STATE = "SAME_CALL_READS_THE_STATE"
    """The write may have happened (a command, a schedule create, a schedule fire). The same call again is safe: it finds
    the state that the first call set, or sets it now, and its answer says which state it found. `app.repeat` does not
    take it."""
    RECONCILE_BY_IDS = "RECONCILE_BY_IDS"
    """No call can tell whether the first call committed. Reconcile by the run ids."""
    AFTER_CALLER_TRANSACTION_RESTART = "AFTER_CALLER_TRANSACTION_RESTART"
    """The caller transaction can only roll back. Run the whole transaction again."""

class TransientCode(StrEnum):
    """The codes of `TransientError`: the database could not serve the call, and no try can have written."""
    DATABASE_UNREACHABLE = "DATABASE_UNREACHABLE"
    DATABASE_CONNECTION_LOST = "DATABASE_CONNECTION_LOST"
    DATABASE_POOL_WAIT_TIMED_OUT = "DATABASE_POOL_WAIT_TIMED_OUT"
    DATABASE_CONNECTION_LIMIT_REACHED = "DATABASE_CONNECTION_LIMIT_REACHED"
    DATABASE_SERVER_RESOURCES_EXHAUSTED = "DATABASE_SERVER_RESOURCES_EXHAUSTED"
    DATABASE_SERVER_OUT_OF_MEMORY = "DATABASE_SERVER_OUT_OF_MEMORY"
    DATABASE_TRANSACTION_CONFLICT = "DATABASE_TRANSACTION_CONFLICT"
    DATABASE_TRANSACTION_ROLLED_BACK = "DATABASE_TRANSACTION_ROLLED_BACK"
    DATABASE_LOCK_WAIT_TIMED_OUT = "DATABASE_LOCK_WAIT_TIMED_OUT"
    DATABASE_STATEMENT_TIMED_OUT = "DATABASE_STATEMENT_TIMED_OUT"
    DATABASE_SERVER_UNAVAILABLE = "DATABASE_SERVER_UNAVAILABLE"
    DATABASE_STATEMENT_COMPLETION_UNKNOWN = "DATABASE_STATEMENT_COMPLETION_UNKNOWN"
    ID_RANGE_NOT_OPEN = "ID_RANGE_NOT_OPEN"
    KEY_MOVED_DURING_CALL = "KEY_MOVED_DURING_CALL"
    APP_DATABASE_UNREACHABLE = "APP_DATABASE_UNREACHABLE"
    TEST_DATABASE_IN_USE = "TEST_DATABASE_IN_USE"
    DATABASE_SERVER_INTERNAL_ERROR = "DATABASE_SERVER_INTERNAL_ERROR"
    DATABASE_CONNECTION_EXCEPTION = "DATABASE_CONNECTION_EXCEPTION"
    DATABASE_CONNECTION_REJECTED = "DATABASE_CONNECTION_REJECTED"
    DATABASE_CONNECTION_CLOSED = "DATABASE_CONNECTION_CLOSED"
    DATABASE_CONNECTION_DISCARDED = "DATABASE_CONNECTION_DISCARDED"
    DATABASE_PROTOCOL_VIOLATION = "DATABASE_PROTOCOL_VIOLATION"
    DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT = "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
    DATABASE_TRANSACTION_RESOLUTION_UNKNOWN = "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN"
    DATABASE_DEADLOCK_DETECTED = "DATABASE_DEADLOCK_DETECTED"
    DATABASE_TRANSACTION_INTEGRITY_VIOLATION = "DATABASE_TRANSACTION_INTEGRITY_VIOLATION"
    DATABASE_SERVER_ADMIN_SHUTDOWN = "DATABASE_SERVER_ADMIN_SHUTDOWN"
    DATABASE_SERVER_CRASH_SHUTDOWN = "DATABASE_SERVER_CRASH_SHUTDOWN"
    DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE = "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE"
    DATABASE_OBJECT_IN_USE = "DATABASE_OBJECT_IN_USE"
    DATABASE_STORAGE_FAILED = "DATABASE_STORAGE_FAILED"
    CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED = "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED"
    """The client has the most calls in flight that it may have. The call was not sent, and a later call can work."""

class DeployCode(StrEnum):
    """The codes of `DeployError`: the call is valid, and the deployment is not ready."""
    DATABASE_SERVER_DISK_FULL = "DATABASE_SERVER_DISK_FULL"
    DATABASE_AUTHENTICATION_REFUSED = "DATABASE_AUTHENTICATION_REFUSED"
    DATABASE_PERMISSION_DENIED = "DATABASE_PERMISSION_DENIED"
    DATABASE_SCHEMA_OBJECT_MISSING = "DATABASE_SCHEMA_OBJECT_MISSING"
    DATABASE_SCHEMA_NEWER_THAN_CLIENT = "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
    DATABASE_SCHEMA_OLDER_THAN_CLIENT = "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
    SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS = "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS"
    DATABASE_SCHEMA_NOT_OWN_CHAIN = "DATABASE_SCHEMA_NOT_OWN_CHAIN"
    DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH = "DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH"
    DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT = "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT"
    DATABASE_OF_OTHER_CLIENT_FAMILY = "DATABASE_OF_OTHER_CLIENT_FAMILY"
    DATABASE_READ_ONLY = "DATABASE_READ_ONLY"
    DATABASE_CONFIGURATION_LIMIT_REACHED = "DATABASE_CONFIGURATION_LIMIT_REACHED"
    DATABASE_DROPPED = "DATABASE_DROPPED"
    TASK_NOT_REGISTERED = "TASK_NOT_REGISTERED"
    WORKFLOW_VERSION_NOT_REGISTERED = "WORKFLOW_VERSION_NOT_REGISTERED"
    NAME_NEVER_REGISTERED = "NAME_NEVER_REGISTERED"
    QUEUE_NOT_REGISTERED = "QUEUE_NOT_REGISTERED"
    QUEUE_NOT_SERVED_FOR_TASK_MODE = "QUEUE_NOT_SERVED_FOR_TASK_MODE"
    RETENTION_CLASS_NOT_REGISTERED = "RETENTION_CLASS_NOT_REGISTERED"
    RUN_LIMIT_NOT_REGISTERED = "RUN_LIMIT_NOT_REGISTERED"
    RUN_LIMIT_OF_DEFINITION_DIFFERS = "RUN_LIMIT_OF_DEFINITION_DIFFERS"
    OPTIONS_OF_DEFINITION_DIFFER = "OPTIONS_OF_DEFINITION_DIFFER"
    """The call left an option out, and the definition has another value for it now than when the call was made. The
    repeat wrote nothing."""
    SCHEDULE_NOT_REGISTERED = "SCHEDULE_NOT_REGISTERED"
    SCHEDULE_TARGET_NOT_REGISTERED = "SCHEDULE_TARGET_NOT_REGISTERED"
    CLUSTER_SETTINGS_NOT_REGISTERED = "CLUSTER_SETTINGS_NOT_REGISTERED"
    SENDS_AND_STARTS_TURNED_OFF = "SENDS_AND_STARTS_TURNED_OFF"
    CLIENT_CLOCK_SKEW_TOO_LARGE = "CLIENT_CLOCK_SKEW_TOO_LARGE"
    VALUE_OVER_REGISTERED_LIMIT = "VALUE_OVER_REGISTERED_LIMIT"
    BATCH_TOO_LARGE = "BATCH_TOO_LARGE"
    CALLER_CONNECTION_OTHER_DATABASE = "CALLER_CONNECTION_OTHER_DATABASE"
    APP_DATABASE_READ_REFUSED = "APP_DATABASE_READ_REFUSED"
    RUN_VALUE_UNREADABLE = "RUN_VALUE_UNREADABLE"
    RUN_ERROR_CODE_UNKNOWN = "RUN_ERROR_CODE_UNKNOWN"
    VALUE_CODEC_REFUSED = "VALUE_CODEC_REFUSED"
    END_HOOK_TARGET_MAXIMUM_REACHED = "END_HOOK_TARGET_MAXIMUM_REACHED"
    DATABASE_CONNECTION_SETTINGS_UNREADABLE = "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
    RUN_LIMIT_DEFINITION_CONFLICT = "RUN_LIMIT_DEFINITION_CONFLICT"
    TASK_RUN_LIMIT_CONFLICT = "TASK_RUN_LIMIT_CONFLICT"
    RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD = "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD"
    WORKFLOW_FORM_CONFLICT = "WORKFLOW_FORM_CONFLICT"
    VERSION_DEFINITION_CONFLICT = "VERSION_DEFINITION_CONFLICT"
    SCHEDULE_NAME_OWNED_BY_DATA = "SCHEDULE_NAME_OWNED_BY_DATA"
    SCHEDULE_NAME_OWNED_BY_OTHER_SET = "SCHEDULE_NAME_OWNED_BY_OTHER_SET"
    WORKER_HOST_NAME_INVALID = "WORKER_HOST_NAME_INVALID"
    REGISTRY_ID_RANGE_EXHAUSTED = "REGISTRY_ID_RANGE_EXHAUSTED"
    WORKER_PLACEMENT_NOT_ON_LINUX = "WORKER_PLACEMENT_NOT_ON_LINUX"
    WORKER_ALLOWED_CPUS_UNREADABLE = "WORKER_ALLOWED_CPUS_UNREADABLE"
    WORKER_TOO_FEW_CORES_FOR_OWN_CORE = "WORKER_TOO_FEW_CORES_FOR_OWN_CORE"
    WORKER_CPU_TOPOLOGY_UNREADABLE = "WORKER_CPU_TOPOLOGY_UNREADABLE"
    WORKER_THREADS_UNLISTED = "WORKER_THREADS_UNLISTED"
    WORKER_THREADS_ABOVE_MAXIMUM = "WORKER_THREADS_ABOVE_MAXIMUM"
    WORKER_THREAD_CPUS_REFUSED = "WORKER_THREAD_CPUS_REFUSED"
    CHILD_START_HOOK_FAILED = "CHILD_START_HOOK_FAILED"
    CHILD_BOOT_ATTEMPTS_EXHAUSTED = "CHILD_BOOT_ATTEMPTS_EXHAUSTED"
    CHILD_BASELINE_OVER_LIMIT = "CHILD_BASELINE_OVER_LIMIT"
    APP_PRELOAD_REFUSED = "APP_PRELOAD_REFUSED"
    SESSION_URL_KEEPS_NO_SESSION_STATE = "SESSION_URL_KEEPS_NO_SESSION_STATE"
    APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED = "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED"
    LISTENER_SUBSCRIPTION_LIMIT_REACHED = "LISTENER_SUBSCRIPTION_LIMIT_REACHED"
    DATABASE_DATA_CORRUPTED = "DATABASE_DATA_CORRUPTED"
    APP_DATABASE_IS_ENGINE_DATABASE = "APP_DATABASE_IS_ENGINE_DATABASE"
    APP_DATABASE_OUTBOX_SCHEMA_OLD = "APP_DATABASE_OUTBOX_SCHEMA_OLD"
    APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION = "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION"
    DATABASE_AUTHORIZATION_SPECIFICATION_INVALID = "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID"
    DATABASE_TABLE_MISSING = "DATABASE_TABLE_MISSING"
    DATABASE_COLUMN_MISSING = "DATABASE_COLUMN_MISSING"
    DATABASE_FUNCTION_MISSING = "DATABASE_FUNCTION_MISSING"
    DATABASE_SCHEMA_MISSING = "DATABASE_SCHEMA_MISSING"
    DATABASE_INSTALLATION_NOT_RECORDED = "DATABASE_INSTALLATION_NOT_RECORDED"
    DATABASE_INSTALLATION_TABLE_MISSING = "DATABASE_INSTALLATION_TABLE_MISSING"
    DATABASE_SERVER_VERSION_UNSUPPORTED = "DATABASE_SERVER_VERSION_UNSUPPORTED"
    WAKE_UP_ROUTE_NOT_REGISTERED = "WAKE_UP_ROUTE_NOT_REGISTERED"
    TASK_NOT_QUEUED = "TASK_NOT_QUEUED"
    DATABASE_CONNECTION_VARIABLE_REFUSED = "DATABASE_CONNECTION_VARIABLE_REFUSED"
    DATABASE_PASSWORD_MISSING = "DATABASE_PASSWORD_MISSING"
    DATABASE_AUTHENTICATION_FAILED_IN_CLIENT = "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
    DATABASE_SERVER_CERTIFICATE_REFUSED = "DATABASE_SERVER_CERTIFICATE_REFUSED"
    DATABASE_PARTITION_MISSING = "DATABASE_PARTITION_MISSING"

class CallerTransactionCode(StrEnum):
    """The causes of `CallerTransactionFailed` that are neither a transient nor a deployment code."""
    TRANSACTION_ALREADY_ABORTED = "TRANSACTION_ALREADY_ABORTED"
    """The caller's transaction was aborted before this call (SQLSTATE 25P02): a statement or a call before it failed."""
    SQLSTATE_NOT_CLASSIFIED = "SQLSTATE_NOT_CLASSIFIED"
    """The server refused a statement of the call with a SQLSTATE that Perennial does not classify. `detail` has it."""
    CALLER_DRIVER_FAILED = "CALLER_DRIVER_FAILED"
    """The driver failed a statement of the call and gave no SQLSTATE that can be read. `detail` has the text of the driver."""

class InvalidCallCode(StrEnum):
    """The codes of `InvalidCall`: an argument failed the check at the boundary."""
    INPUT_REFUSED = "INPUT_REFUSED"
    PAYLOAD_REFUSED = "PAYLOAD_REFUSED"
    VALUE_TOO_LARGE = "VALUE_TOO_LARGE"
    DEADLINE_NOT_AFTER_DUE_TIME = "DEADLINE_NOT_AFTER_DUE_TIME"
    DUE_TIME_OVER_MAXIMUM = "DUE_TIME_OVER_MAXIMUM"
    COUNT_OUT_OF_RANGE = "COUNT_OUT_OF_RANGE"
    TEXT_SIZE_OUT_OF_RANGE = "TEXT_SIZE_OUT_OF_RANGE"
    DURATION_OUT_OF_RANGE = "DURATION_OUT_OF_RANGE"
    BYTE_SIZE_OUT_OF_RANGE = "BYTE_SIZE_OUT_OF_RANGE"
    TIME_ZONE_MISSING = "TIME_ZONE_MISSING"
    NAME_INVALID = "NAME_INVALID"
    TEXT_FORM_MALFORMED = "TEXT_FORM_MALFORMED"
    TEXT_OF_ANOTHER_KIND = "TEXT_OF_ANOTHER_KIND"
    TEXT_FROM_NEWER_FORMAT = "TEXT_FROM_NEWER_FORMAT"
    TEXT_OF_ANOTHER_DEFINITION = "TEXT_OF_ANOTHER_DEFINITION"
    SIGNAL_NOT_DECLARED = "SIGNAL_NOT_DECLARED"
    PUBLISHED_VALUE_NOT_DECLARED = "PUBLISHED_VALUE_NOT_DECLARED"
    NOT_A_FIRE_TIME_OF_PATTERN = "NOT_A_FIRE_TIME_OF_PATTERN"
    WORKER_CONFIG_MISSING = "WORKER_CONFIG_MISSING"
    WORKER_ENTRY_NOT_RERUNNABLE = "WORKER_ENTRY_NOT_RERUNNABLE"
    TEST_DATABASE_IS_PRODUCTION = "TEST_DATABASE_IS_PRODUCTION"
    DURATION_OVER_MAXIMUM = "DURATION_OVER_MAXIMUM"
    STEP_OF_ANOTHER_DEFINITION = "STEP_OF_ANOTHER_DEFINITION"
    NODE_ID_ON_DURABLE_FUNCTION_RUN = "NODE_ID_ON_DURABLE_FUNCTION_RUN"
    APP_DATABASE_NOT_IN_CONFIG = "APP_DATABASE_NOT_IN_CONFIG"
    CURSOR_OF_ANOTHER_LIST = "CURSOR_OF_ANOTHER_LIST"
    KEY_REPEATED_IN_BATCH = "KEY_REPEATED_IN_BATCH"
    BATCH_ITEM_OF_ANOTHER_DEFINITION = "BATCH_ITEM_OF_ANOTHER_DEFINITION"
    CALL_OF_ANOTHER_DATABASE = "CALL_OF_ANOTHER_DATABASE"
    FEED_START_POSITION_OUT_OF_RANGE = "FEED_START_POSITION_OUT_OF_RANGE"
    RUN_LIMIT_HAS_NO_KEY_FIELD = "RUN_LIMIT_HAS_NO_KEY_FIELD"
    RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN = "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN"
    STEP_NOT_IN_SEGMENT = "STEP_NOT_IN_SEGMENT"
    RUN_LIMIT_KEY_MISSING = "RUN_LIMIT_KEY_MISSING"
    ERROR_CODE_TEXT_INVALID = "ERROR_CODE_TEXT_INVALID"
    END_HOOK_TARGET_NOT_QUEUED_TASK = "END_HOOK_TARGET_NOT_QUEUED_TASK"
    RUN_LIMIT_KEY_ON_END_HOOK_TARGET = "RUN_LIMIT_KEY_ON_END_HOOK_TARGET"
    WAIT_NEEDS_UNTIL = "WAIT_NEEDS_UNTIL"
    WAIT_ALL_SIGNAL_NOT_EARLY = "WAIT_ALL_SIGNAL_NOT_EARLY"
    TIME_BEFORE_MINIMUM = "TIME_BEFORE_MINIMUM"
    TIME_NOT_WHOLE_MICROSECONDS = "TIME_NOT_WHOLE_MICROSECONDS"
    CALLER_TRANSACTION_NOT_OPEN = "CALLER_TRANSACTION_NOT_OPEN"
    TEXT_NOT_UTF8 = "TEXT_NOT_UTF8"
    DURATION_NOT_WHOLE_MICROSECONDS = "DURATION_NOT_WHOLE_MICROSECONDS"
    SIGNAL_NAME_RESERVED = "SIGNAL_NAME_RESERVED"
    WINDOW_ENDS_BEFORE_START = "WINDOW_ENDS_BEFORE_START"
    BATCH_EMPTY = "BATCH_EMPTY"
    QUEUE_NAME_INVALID = "QUEUE_NAME_INVALID"
    CALL_STORAGE_MISMATCH = "CALL_STORAGE_MISMATCH"
    INPUT_NOT_JSON = "INPUT_NOT_JSON"
    ID_GENERATION_FAILED = "ID_GENERATION_FAILED"
    TEXT_HAS_NUL = "TEXT_HAS_NUL"
    SIGNAL_MATCH_KEY_MISSING = "SIGNAL_MATCH_KEY_MISSING"
    SIGNAL_MATCH_KEY_NOT_TAKEN = "SIGNAL_MATCH_KEY_NOT_TAKEN"

class ReasonCode(StrEnum):
    """The code of each reason that has exactly one code."""
    INVALID_CONFIG = "INVALID_CONFIG"
    LOST_REPLY = "LOST_REPLY"
    OUTCOME_UNKNOWABLE = "OUTCOME_UNKNOWABLE"
    CALLER_TRANSACTION_FAILED = "CALLER_TRANSACTION_FAILED"
    APPLY_REFUSED = "APPLY_REFUSED"
    RUN_LIMIT_FULL = "RUN_LIMIT_FULL"
    RUN_NOT_FOUND = "RUN_NOT_FOUND"
    RUN_DROPPED_BY_RETENTION = "RUN_DROPPED_BY_RETENTION"
    RUN_DROPPED_OUTSIDE_RETENTION = "RUN_DROPPED_OUTSIDE_RETENTION"
    RUN_NOT_FOUND_MAY_STILL_COMMIT = "RUN_NOT_FOUND_MAY_STILL_COMMIT"
    RUN_OF_ANOTHER_DEFINITION = "RUN_OF_ANOTHER_DEFINITION"
    RUN_ALREADY_ENDED = "RUN_ALREADY_ENDED"
    SIGNAL_REFUSED_WORKFLOW_RUN_ENDING = "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING"
    SIGNAL_BUFFER_FULL = "SIGNAL_BUFFER_FULL"
    SIGNAL_DEDUP_KEY_CONFLICT = "SIGNAL_DEDUP_KEY_CONFLICT"
    COMMAND_NOT_ALLOWED_IN_STATE = "COMMAND_NOT_ALLOWED_IN_STATE"
    CANCEL_REFUSED_TASK_RUNNING = "CANCEL_REFUSED_TASK_RUNNING"
    TASK_RUN_IS_STEP_OF_WORKFLOW_RUN = "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN"
    COMMAND_ON_OWN_RUN = "COMMAND_ON_OWN_RUN"
    ATTEMPT_LOST_CLAIM = "ATTEMPT_LOST_CLAIM"
    NOT_QUARANTINED = "NOT_QUARANTINED"
    QUARANTINE_NOT_CURRENT = "QUARANTINE_NOT_CURRENT"
    VERSION_MOVE_CHANGES_RUN_LIMIT = "VERSION_MOVE_CHANGES_RUN_LIMIT"
    VERSION_MOVE_DROPS_BUFFERED_SIGNAL = "VERSION_MOVE_DROPS_BUFFERED_SIGNAL"
    VALUE_ERASED = "VALUE_ERASED"
    ID_RANGE_CLOSED = "ID_RANGE_CLOSED"
    BATCH_ITEM_REFUSED = "BATCH_ITEM_REFUSED"
    BATCH_ITEM_KEY_CONFLICT = "BATCH_ITEM_KEY_CONFLICT"
    BATCH_ITEM_RUN_LIMIT_FULL = "BATCH_ITEM_RUN_LIMIT_FULL"
    REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED = "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED"
    RERUN_SOURCE_IS_CHILD = "RERUN_SOURCE_IS_CHILD"
    RERUN_REFUSED_SOURCE_COMPLETED = "RERUN_REFUSED_SOURCE_COMPLETED"
    RERUN_REFUSED_SOURCE_NOT_ENDED = "RERUN_REFUSED_SOURCE_NOT_ENDED"
    KEY_RUN_ENDING = "KEY_RUN_ENDING"
    KEY_RUN_ENDED_INSIDE_WINDOW = "KEY_RUN_ENDED_INSIDE_WINDOW"
    KEY_RUN_ENDED_KEY_KEPT_FOREVER = "KEY_RUN_ENDED_KEY_KEPT_FOREVER"
    TOKEN_OF_ANOTHER_RUN = "TOKEN_OF_ANOTHER_RUN"
    WAIT_TARGET_RUNS_INSIDE_WAKE_UP = "WAIT_TARGET_RUNS_INSIDE_WAKE_UP"
    NEW_SEGMENT_WITH_OPEN_STEPS = "NEW_SEGMENT_WITH_OPEN_STEPS"
    FIRE_TIME_TAKEN_BY_ANOTHER_RUN = "FIRE_TIME_TAKEN_BY_ANOTHER_RUN"
    SCHEDULE_OWNED_BY_CODE = "SCHEDULE_OWNED_BY_CODE"
    SCHEDULE_WAS_REMOVED = "SCHEDULE_WAS_REMOVED"
    STEP_NOT_IN_GRAPH = "STEP_NOT_IN_GRAPH"
    STEP_NOT_RECORDED_YET = "STEP_NOT_RECORDED_YET"
    GRAPH_NOT_BUILT_YET = "GRAPH_NOT_BUILT_YET"
    FEED_GAP = "FEED_GAP"
    FEED_READER_NOT_REGISTERED = "FEED_READER_NOT_REGISTERED"
    FEED_POSITION_AHEAD_OF_READER = "FEED_POSITION_AHEAD_OF_READER"
    WORKER_NOT_FOUND = "WORKER_NOT_FOUND"
    WORKER_ALREADY_DECLARED_DEAD = "WORKER_ALREADY_DECLARED_DEAD"
    ITEM_LIMIT_REACHED = "ITEM_LIMIT_REACHED"
    END_JOIN_NOT_MET = "END_JOIN_NOT_MET"
    NODE_SKIPPED = "NODE_SKIPPED"
    CHILD_STEP_KEPT_RUNNING = "CHILD_STEP_KEPT_RUNNING"

class BuiltInCode(StrEnum):
    """Failure codes that Perennial writes (never declared by user code)."""
    UNHANDLED_EXCEPTION = "UNHANDLED_EXCEPTION"
    RETURN_TYPE_MISMATCH = "RETURN_TYPE_MISMATCH"
    RETURN_NOT_A_TASK_RESULT = "RETURN_NOT_A_TASK_RESULT"
    RESULT_DOES_NOT_READ_BACK = "RESULT_DOES_NOT_READ_BACK"
    """The stored form of the returned value reads back as another value: a class of it changes a field when it is made.
    Nothing is stored."""
    RETURN_VALUE_NOT_STORABLE = "RETURN_VALUE_NOT_STORABLE"
    """The body returned a value, or the data of a declared error, of the declared type that has no stored form: it breaks a rule of a stored value, such as a float that is not finite."""
    RETURN_TEXT_NOT_JSON = "RETURN_TEXT_NOT_JSON"
    """The body ran, but the text that the client writer gave for the returned value is not valid JSON. A retry policy can name it."""
    STORED_INPUT_UNREADABLE = "STORED_INPUT_UNREADABLE"
    TASK_RUN_RECORD_UNREADABLE = "TASK_RUN_RECORD_UNREADABLE"
    TASK_RUN_BEGIN_REFUSED = "TASK_RUN_BEGIN_REFUSED"
    RESULT_TOO_LARGE = "RESULT_TOO_LARGE"
    TASK_TIMEOUT = "TASK_TIMEOUT"
    TASK_STUCK = "TASK_STUCK"
    TASK_STUCK_AFTER_RETURN = "TASK_STUCK_AFTER_RETURN"
    """The body returned, and the encode and the send of its result made no progress, so the worker ended the child
    process. A retry runs a body again that had returned: `Retry` must name this code."""
    INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT = "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
    INLINE_STEP_STOPPED_BY_DATABASE_FAILURE = "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE"
    """The end of an inline step was not written, because a database call of its wake-up failed."""
    STEP_TRANSACTION_ABORTED = "STEP_TRANSACTION_ABORTED"
    """The body of a database step went on after a refused call or a failed statement of its transaction, so its writes could only roll back."""
    ATTEMPT_CRASHED_ITS_CHILD_PROCESS = "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
    """The attempt was alone in a fresh child process, and the child died for no cause that the protocol names: a signal, or an exit code outside the protocol. The attempt is blamed."""
    ATTEMPT_PASSED_CHILD_MEMORY_LIMIT = "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT"
    """The attempt was alone in a fresh child process, and the child went above its memory limit and ended itself. The body ran. The attempt is blamed, so its next attempt runs alone."""
    ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS = "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"
    ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED = "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
    ATTEMPT_LOST_WITH_WORKER = "ATTEMPT_LOST_WITH_WORKER"
    ATTEMPT_LOST_NOT_HELD_BY_WORKER = "ATTEMPT_LOST_NOT_HELD_BY_WORKER"
    """The database shows the attempt begun, and its worker lives and does not hold it: a failover lost the record of its end. `PROCESS_LOSS_CODES` does not hold this code."""
    ATTEMPT_LOST_AT_WORKER_SHUTDOWN = "ATTEMPT_LOST_AT_WORKER_SHUTDOWN"
    ATTEMPT_LOST_SEAT_LEASE_EXPIRED = "ATTEMPT_LOST_SEAT_LEASE_EXPIRED"
    ATTEMPT_LOST_SEAT_DEFECT = "ATTEMPT_LOST_SEAT_DEFECT"
    ATTEMPT_LOST_SEAT_START_TIMED_OUT = "ATTEMPT_LOST_SEAT_START_TIMED_OUT"
    ATTEMPT_LOST_SEAT_START_FAILED = "ATTEMPT_LOST_SEAT_START_FAILED"
    ATTEMPT_LOST_BEFORE_BODY_START = "ATTEMPT_LOST_BEFORE_BODY_START"
    """The client process could not begin the body: its runtime was ending, or the run could not be handed to the body. No body ran. The attempt is not blamed. `PROCESS_LOSS_CODES` holds this code."""
    ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED = "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED"
    """The body began, and the child process that ran it was ending, so its runtime stopped under the body. The body may have run in part, and no result is there. The attempt is not blamed. `PROCESS_LOSS_CODES` holds this code."""
    ATTEMPT_LOST_AFTER_BODY_RETURNED = "ATTEMPT_LOST_AFTER_BODY_RETURNED"
    """The body returned, and the runtime of the client process stopped before its result went out. The result is lost. The attempt is not blamed. A retry runs a body again that had returned, so `PROCESS_LOSS_CODES` does not hold this code."""
    ATTEMPT_LOST_CLIENT_DEFECT = "ATTEMPT_LOST_CLIENT_DEFECT"
    """A defect of the client library or its bridge ended the attempt. The body can have run. The attempt is not blamed."""
    NEIGHBOUR_BLOCKED_LOOP = "NEIGHBOUR_BLOCKED_LOOP"
    NEIGHBOUR_STUCK = "NEIGHBOUR_STUCK"
    TASK_BLOCKED_EVENT_LOOP = "TASK_BLOCKED_EVENT_LOOP"
    STEP_INPUT_REFUSED = "STEP_INPUT_REFUSED"
    RUN_LIMIT_FULL = "RUN_LIMIT_FULL"
    CHILD_DEPTH_LIMIT_REACHED = "CHILD_DEPTH_LIMIT_REACHED"
    SIGNAL_WAIT_TIMED_OUT = "SIGNAL_WAIT_TIMED_OUT"
    UNHANDLED_FAILED_OUTCOME = "UNHANDLED_FAILED_OUTCOME"
    """The body returned while a failed outcome of one of its calls was never looked at. No retry takes it unless `Retry.on` lists it."""
    FAILED_OUTCOME_RETURNED = "FAILED_OUTCOME_RETURNED"
    """The body returned the failed outcome of one of its calls; `detail` names the call. No retry takes it unless `Retry.on` lists it."""
    UNHANDLED_MAYBE_OUTCOME = "UNHANDLED_MAYBE_OUTCOME"
    """The body returned while a Maybe outcome of one of its calls was never looked at (the write may have happened). No retry takes it, and `create` refuses a `Retry.on` that names it (`RETRY_ON_UNHANDLED_MAYBE_OUTCOME`)."""
    WORKER_RESOLUTION_ERROR = "WORKER_RESOLUTION_ERROR"
    RESULT_REFUSED_BY_VALUE_CODEC = "RESULT_REFUSED_BY_VALUE_CODEC"
    """The body ran, but the app's value codec refused, raised, or panicked on its result. A retry policy can name it."""
    RESULT_REFUSED_BY_DATABASE = "RESULT_REFUSED_BY_DATABASE"
    """The body ran, but PostgreSQL refused a field of the attempt end (SQLSTATE class 22 or 23). A retry policy can name it."""
    RESULT_ENCODE_RAISED = "RESULT_ENCODE_RAISED"
    """The body returned, and the encode of its value raised: code of the app that the encode runs raised. A retry runs the body again."""
    TASK_CANCELLED = "TASK_CANCELLED"
    VALUE_TOO_LARGE_TO_RECORD = "VALUE_TOO_LARGE_TO_RECORD"
    VALUE_TOO_LARGE_TO_PUBLISH = "VALUE_TOO_LARGE_TO_PUBLISH"

class WorkflowFailureCause(StrEnum):
    """Why a workflow run failed when its code returned no declared error."""
    FAILED_BY_OPERATOR = "FAILED_BY_OPERATOR"
    FAILED_BY_RUN = "FAILED_BY_RUN"
    END_JOIN_NOT_MET = "END_JOIN_NOT_MET"

class CancelCause(StrEnum):
    """Why a run ended cancelled."""
    TASK_RUN_CANCELLED_BY_OPERATOR = "TASK_RUN_CANCELLED_BY_OPERATOR"
    CANCELLED_BY_WORKFLOW_ENDING = "CANCELLED_BY_WORKFLOW_ENDING"
    STOPPED_BY_WORKFLOW_CODE = "STOPPED_BY_WORKFLOW_CODE"
    CANCELLED_BY_OPERATOR = "CANCELLED_BY_OPERATOR"
    CANCELLED_BY_RUN = "CANCELLED_BY_RUN"
    CANCELLED_BY_PARENT = "CANCELLED_BY_PARENT"
    END_REQUEST_ACCEPTED_BY_CODE = "END_REQUEST_ACCEPTED_BY_CODE"
    END_WINDOW_PASSED = "END_WINDOW_PASSED"
    END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE = "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE"
    END_WINDOW_PASSED_WHILE_QUEUE_PAUSED = "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED"
    REFUSED_BY_RUN_LIMIT = "REFUSED_BY_RUN_LIMIT"

class DeadlineCause(StrEnum):
    """Where a run waited when its deadline passed."""
    DEADLINE_PASSED_BEFORE_ATTEMPT = "DEADLINE_PASSED_BEFORE_ATTEMPT"
    DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE = "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
    DEADLINE_PASSED_WHILE_QUEUE_PAUSED = "DEADLINE_PASSED_WHILE_QUEUE_PAUSED"
    WORKFLOW_RUN_DEADLINE_PASSED = "WORKFLOW_RUN_DEADLINE_PASSED"
    WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE = "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
    WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED = "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED"

class QuarantineReason(StrEnum):
    """Why the engine quarantined a workflow run."""
    WORKFLOW_CODE_RAISED = "WORKFLOW_CODE_RAISED"
    JOURNAL_MISMATCH = "JOURNAL_MISMATCH"
    STEP_INPUT_CHANGED = "STEP_INPUT_CHANGED"
    WAKE_UP_CRASH_LIMIT_REACHED = "WAKE_UP_CRASH_LIMIT_REACHED"
    """The count of failed wake-ups of the run reached `wake_up_crash_limit` at a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run, or a body that did not stop. Or a worker with a lower limit began a wake-up of the run, and the count was at that limit already."""
    STEP_NOT_IN_DEFINITIONS = "STEP_NOT_IN_DEFINITIONS"
    SENT_RUN_NOT_IN_DEFINITIONS = "SENT_RUN_NOT_IN_DEFINITIONS"
    OBSERVED_RUN_NOT_IN_DEFINITIONS = "OBSERVED_RUN_NOT_IN_DEFINITIONS"
    SEGMENT_FULL = "SEGMENT_FULL"
    RECORD_UNREADABLE = "RECORD_UNREADABLE"
    """A stored record of the run cannot be read, or does not decode into its declared type: the input of the run, a step outcome, a signal payload, a reply; or a row that Perennial keeps for the run breaks its contract. The detail names the record."""
    GRAPH_BUILD_REFUSED = "GRAPH_BUILD_REFUSED"
    WAKE_UP_END_NOT_RECORDED = "WAKE_UP_END_NOT_RECORDED"
    END_HOOK_TARGET_NOT_IN_DEFINITIONS = "END_HOOK_TARGET_NOT_IN_DEFINITIONS"
    NEW_SEGMENT_VERSION_NOT_REGISTERED = "NEW_SEGMENT_VERSION_NOT_REGISTERED"
    DURABLE_SUSPEND_SWALLOWED = "DURABLE_SUSPEND_SWALLOWED"
    STEP_START_DEPLOYMENT_PROBLEM = "STEP_START_DEPLOYMENT_PROBLEM"
    DATABASE_STATEMENT_REFUSED = "DATABASE_STATEMENT_REFUSED"
    """The database refused a statement of Perennial for this run, for a cause that stays, in the wake-up that reached `wake_up_crash_limit`. The detail names the statement, the SQLSTATE and the text of the server."""
    NEW_SEGMENT_DROPS_BUFFERED_SIGNAL = "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL"
    NEW_SEGMENT_CHANGES_RUN_LIMIT = "NEW_SEGMENT_CHANGES_RUN_LIMIT"
    RETURN_TYPE_MISMATCH = "RETURN_TYPE_MISMATCH"
    """The function returned a value that is not of its declared type. A corrected build and `unblock` complete the run."""
    RETURN_NOT_A_TASK_RESULT = "RETURN_NOT_A_TASK_RESULT"
    """The function returned something that is no result of a workflow."""
    RETURN_VALUE_NOT_STORABLE = "RETURN_VALUE_NOT_STORABLE"
    """The function returned a value, or the data of a declared error, of the declared type that has no stored form."""
    RETURN_TEXT_NOT_JSON = "RETURN_TEXT_NOT_JSON"
    """The text of the returned value is no JSON, so no row can hold it: the writer of the text has a fault. A corrected build and `unblock` complete the run."""
    RESULT_DOES_NOT_READ_BACK = "RESULT_DOES_NOT_READ_BACK"
    """The function returned a value, or the data of a declared error, that reads back from its stored form as another value: a class of it changes a field when it is made. Only the Python client gives it. A corrected build and `unblock` complete the run."""
    RESULT_REFUSED_BY_VALUE_CODEC = "RESULT_REFUSED_BY_VALUE_CODEC"
    """The value codec of the app failed on the value that ends the run, in the wake-up that reached `wake_up_crash_limit`. The detail names what the codec did. `unblock` completes the run when the codec works again."""
class CallName(Enum):
    """The call named by a reason subject, or targeted by `TestRuntime.lose_next_reply`. A refusal of `create` or
    `check` names `CREATE` or `CHECK`."""
    SEND = "SEND"
    SEND_BATCH = "SEND_BATCH"
    START = "START"
    START_BATCH = "START_BATCH"
    SIGNAL = "SIGNAL"
    SIGNAL_OR_START = "SIGNAL_OR_START"
    RERUN = "RERUN"
    REPEAT = "REPEAT"
    RUN_FOR_KEY = "RUN_FOR_KEY"
    HELD_ANSWER = "HELD_ANSWER"
    WAIT = "WAIT"
    WAIT_CHANGE = "WAIT_CHANGE"
    WAIT_PUBLISHED = "WAIT_PUBLISHED"
    WAIT_REPLY = "WAIT_REPLY"
    WAIT_OUTPUT = "WAIT_OUTPUT"
    STATE = "STATE"
    INPUT = "INPUT"
    PUBLISHED = "PUBLISHED"
    ATTEMPTS = "ATTEMPTS"
    STEPS = "STEPS"
    STEP = "STEP"
    END_HOOKS = "END_HOOKS"
    HISTORY = "HISTORY"
    CANCEL_RUN = "CANCEL_RUN"
    PAUSE_WORKFLOW_RUN = "PAUSE_WORKFLOW_RUN"
    RESUME_WORKFLOW_RUN = "RESUME_WORKFLOW_RUN"
    UNBLOCK_WORKFLOW_RUN = "UNBLOCK_WORKFLOW_RUN"
    FAIL_WORKFLOW_RUN = "FAIL_WORKFLOW_RUN"
    REQUEST_WORKFLOW_END = "REQUEST_WORKFLOW_END"
    MOVE_WORKFLOW_TO_VERSION = "MOVE_WORKFLOW_TO_VERSION"
    PUBLISH = "PUBLISH"
    READ_PUBLISHED = "READ_PUBLISHED"
    WRITE_OUTPUT = "WRITE_OUTPUT"
    REPLY = "REPLY"
    CREATE_SCHEDULE = "CREATE_SCHEDULE"
    CHANGE_SCHEDULE = "CHANGE_SCHEDULE"
    REMOVE_SCHEDULE = "REMOVE_SCHEDULE"
    PAUSE_SCHEDULE = "PAUSE_SCHEDULE"
    RESUME_SCHEDULE = "RESUME_SCHEDULE"
    FIRE_SCHEDULE = "FIRE_SCHEDULE"
    SCHEDULE_STATE = "SCHEDULE_STATE"
    SCHEDULE_FIRES = "SCHEDULE_FIRES"
    QUEUE_STATE = "QUEUE_STATE"
    PAUSE_QUEUE = "PAUSE_QUEUE"
    RESUME_QUEUE = "RESUME_QUEUE"
    TASK_STATE = "TASK_STATE"
    RUN_TASK_ALONE = "RUN_TASK_ALONE"
    SHARE_TASK_AGAIN = "SHARE_TASK_AGAIN"
    SET_MAX_OPEN = "SET_MAX_OPEN"
    LIMIT_STATE = "LIMIT_STATE"
    LIMIT_RUNS = "LIMIT_RUNS"
    REGISTER_FEED_READER = "REGISTER_FEED_READER"
    UNREGISTER_FEED_READER = "UNREGISTER_FEED_READER"
    READ_FEED = "READ_FEED"
    FEED_POSITION = "FEED_POSITION"
    LIST_RUNS = "LIST_RUNS"
    HEALTH = "HEALTH"
    DRAIN_WORKER = "DRAIN_WORKER"
    REGISTERED_WORKFLOW = "REGISTERED_WORKFLOW"
    DATABASE_TIME = "DATABASE_TIME"
    CHECK_LIVE = "CHECK_LIVE"
    REPLAY_TEST = "REPLAY_TEST"
    INSTALL_OUTBOX = "INSTALL_OUTBOX"
    SERVE = "SERVE"
    CREATE = "CREATE"
    CHECK = "CHECK"
    PARSE = "PARSE"
    TEST_RUNTIME = "TEST_RUNTIME"

class NameKind(Enum):
    TASK = "TASK"
    WORKFLOW = "WORKFLOW"
    SCHEDULE = "SCHEDULE"
    QUEUE = "QUEUE"
    RUN_LIMIT = "RUN_LIMIT"

@final
@dataclass(frozen=True)
class NamedTarget:
    """A target named by its registered name (a task, workflow, schedule, queue or run limit)."""
    kind: NameKind
    name: str

@final
@dataclass(frozen=True)
class SchemaVersions:
    """The schema versions that a schema reason names (`DATABASE_SCHEMA_NEWER_THAN_CLIENT` and the like)."""
    found: int
    build: int
    oldest_served: int | None

@final
@dataclass(frozen=True)
class ReasonSubject:
    """What the reason is about: the call and its target (`None` when the call names no target)."""
    call: CallName
    target: TaskRunId | WorkflowRunId | NamedTarget | SchemaVersions | None

type AnyCode = (
    TransientCode | DeployCode | CallerTransactionCode | InvalidCallCode | ReasonCode | BuiltInCode | WorkflowFailureCause | CancelCause
    | DeadlineCause
)
"""The code of any reason. Each reason class narrows it to its own closed list."""

# --- The base, and one private base per retry value

class Reason:
    """Base of every reason (subclassed only by Perennial). `match reason.retry` answers "what must change before a
    second try can work" for every reason of every call."""
    @property
    def code(self) -> AnyCode: ...
    @property
    def retry(self) -> RetryCondition: ...
    @property
    def subject(self) -> ReasonSubject: ...
    @property
    def detail(self) -> str | None:
        """Text for a log line. `None` when the core gave no message (a `BuiltInFailure` that carries none)."""

class _ReasonWithDetail(Reason):
    """A reason whose `detail` is always text. Only `BuiltInFailure` can lack one (the core gave no message)."""
    @property
    def detail(self) -> str: ...

class _RetryNeverNoMessage(Reason):
    @property
    def retry(self) -> Literal[RetryCondition.NEVER]: ...

class _RetryAfterCallChange(_ReasonWithDetail):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_CALL_CHANGE]: ...

class _RetryNever(_ReasonWithDetail):
    @property
    def retry(self) -> Literal[RetryCondition.NEVER]: ...

class _RetryAfterDeploymentChange(_ReasonWithDetail):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_DEPLOYMENT_CHANGE]: ...

class _RetryLater(_ReasonWithDetail):
    @property
    def retry(self) -> Literal[RetryCondition.LATER]: ...

class _RetryAfterTargetStateChange(_ReasonWithDetail):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_TARGET_STATE_CHANGE]: ...

class _RetryReconcileByIds(_ReasonWithDetail):
    @property
    def retry(self) -> Literal[RetryCondition.RECONCILE_BY_IDS]: ...

class _RetryAfterCallerTransactionRestart(_ReasonWithDetail):
    @property
    def retry(self) -> Literal[RetryCondition.AFTER_CALLER_TRANSACTION_RESTART]: ...

# --- Coded reason classes: generic over the exact codes of one call

@final
class TransientError[C: TransientCode = TransientCode](_RetryLater):
    """The database could not serve the call within `give_up_after`, and no try can have written."""
    @property
    def code(self) -> C: ...

@final
class DeployError[C: DeployCode = DeployCode](_RetryAfterDeploymentChange):
    """The call is valid, and the deployment is not ready. Nothing was written."""
    @property
    def code(self) -> C: ...

@final
class InvalidCall[C: InvalidCallCode = InvalidCallCode](_RetryAfterCallChange):
    """An argument failed the check at the boundary, or a clock gave no time for a run id (`ID_GENERATION_FAILED`: correct
    the clock). Nothing was written. `field` names the argument."""
    @property
    def code(self) -> C: ...
    @property
    def field(self) -> str: ...

# --- "It may have happened"

type _LostReplyRetry = Literal[
    RetryCondition.SAME_CALL_AGAIN, RetryCondition.ONLY_AS_REPEAT, RetryCondition.SAME_CALL_READS_THE_STATE
]

@final
@dataclass(frozen=True)
class ReplyLost:
    """The reply of the call, or of its repeat, was lost. Repeat the call now, as `retry` says."""

@final
@dataclass(frozen=True)
class WorkEndedWithNoAnswer:
    """Perennial ended its work on the call before it had the answer. The log of this process has the cause. Repeat the
    call now, as `retry` says."""

type RepeatRefusalCode = ReasonCode | TransientCode | DeployCode | InvalidCallCode | Literal['KEY_CONFLICT']
"""What can refuse a repeat while the first copy can still commit: a reason code, or `'KEY_CONFLICT'`."""

@final
@dataclass(frozen=True)
class RepeatRefusedFirstMayArrive:
    """The repeat was refused with the code `refusal` and wrote nothing. The first call did not run then, and it can
    still arrive and write. A repeat at `final_from` or later gives a final answer."""
    refusal: RepeatRefusalCode
    final_from: datetime

@final
@dataclass(frozen=True)
class RepeatRefusedFirstStillRuns:
    """The repeat was refused with the code `refusal` and wrote nothing, while the first call ran. Repeat it again."""
    refusal: RepeatRefusalCode

type WhyUnknown = ReplyLost | WorkEndedWithNoAnswer | RepeatRefusedFirstMayArrive | RepeatRefusedFirstStillRuns
"""Why the outcome of a write is unknown."""

@final
class LostReply[Y: _LostReplyRetry = _LostReplyRetry](_ReasonWithDetail):
    """The outcome of a write is unknown after every repeat inside `give_up_after`: its reply was lost, or Perennial
    ended its work on the call before it had the answer. The write may have happened. `retry` says the repair:
    `SAME_CALL_AGAIN` for a call with a key, `ONLY_AS_REPEAT` for a send, a start, a signal or a rerun without one,
    `SAME_CALL_READS_THE_STATE` for a command, a schedule create and a schedule fire. `why` says what is unknown: after
    a refused repeat it holds the refusal, and from when a repeat gives a final answer."""
    @property
    def code(self) -> Literal[ReasonCode.LOST_REPLY]: ...
    @property
    def retry(self) -> Y: ...
    @property
    def why(self) -> WhyUnknown: ...

type LostReplyOnlyAsRepeat = LostReply[Literal[RetryCondition.ONLY_AS_REPEAT]]
"""The lost reply of a send, a batch send, a start, a batch start, a signal, a `signal_or_start` or a rerun with no key. Only `app.repeat(maybe)` repairs it, with the ids of the first call."""
type LostReplyReadsTheState = LostReply[Literal[RetryCondition.SAME_CALL_READS_THE_STATE]]
"""The lost reply of a command, a schedule create or a schedule fire: the same call again is safe, and its answer says which state it found. `app.repeat` does not take the `Maybe...`."""
type LostReplyCallAgain = LostReply[Literal[RetryCondition.SAME_CALL_AGAIN]]
"""The lost reply of a write with a key: the same call again is safe."""

@final
class OutcomeUnknowable(_RetryReconcileByIds):
    """Retention removed the record of the first call, so no call can tell whether it committed. From `app.repeat`,
    `app.held_answer` and a repeated command. Reconcile by `run_ids`. It is empty for a command that names no run: read the
    state of its target."""
    @property
    def code(self) -> Literal[ReasonCode.OUTCOME_UNKNOWABLE]: ...
    @property
    def run_ids(self) -> tuple[TaskRunId | WorkflowRunId, ...]: ...

type MaybeReason = LostReply | OutcomeUnknowable
"""The reasons of a `Maybe...` outcome."""

# --- Reasons with one code

@final
class CallerTransactionFailed[C: TransientCode | DeployCode | CallerTransactionCode = TransientCode | DeployCode | CallerTransactionCode](
    _RetryAfterCallerTransactionRestart
):
    """A statement failed on the caller connection, or the caller's transaction was aborted before the call
    (`TRANSACTION_ALREADY_ABORTED`); the caller transaction can only roll back. `cause` names why: a transient or a
    deployment fault on the caller connection is a cause here, never a `TransientError` of the call (the same call
    in the same transaction cannot work)."""
    @property
    def code(self) -> Literal[ReasonCode.CALLER_TRANSACTION_FAILED]: ...
    @property
    def cause(self) -> C: ...

@final
class ApplyRefused(_RetryAfterDeploymentChange):
    """The caller transaction committed a held call, and its apply was refused. The call never applies."""
    @property
    def code(self) -> Literal[ReasonCode.APPLY_REFUSED]: ...
    @property
    def cause(self) -> DeployError[ApplyRefusedDeploy] | InvalidCall[ApplyRefusedInvalid]: ...

@final
class RunLimitFull(_RetryAfterTargetStateChange):
    """The limit key of the run has no free place, and the limit uses `WhenFull.REFUSE`. Nothing was written."""
    @property
    def code(self) -> Literal[ReasonCode.RUN_LIMIT_FULL]: ...
    @property
    def limit(self) -> str: ...
    @property
    def max_open(self) -> int: ...

@final
class RunNotFound(_RetryNever):
    """No run has this id, and its id window is closed: the run never committed and never will."""
    @property
    def code(self) -> Literal[ReasonCode.RUN_NOT_FOUND]: ...

@final
class RunDroppedByRetention(_RetryNever):
    """Retention removed the run, or a part of its record that this read needs."""
    @property
    def code(self) -> Literal[ReasonCode.RUN_DROPPED_BY_RETENTION]: ...

@final
class RunDroppedOutsideRetention(_RetryNever):
    """Something other than retention dropped the partition of the run; if the run existed, its record is gone."""
    @property
    def code(self) -> Literal[ReasonCode.RUN_DROPPED_OUTSIDE_RETENTION]: ...

@final
class RunNotFoundMayStillCommit(_RetryAfterTargetStateChange):
    """No run has this id yet, and its id window is still open."""
    @property
    def code(self) -> Literal[ReasonCode.RUN_NOT_FOUND_MAY_STILL_COMMIT]: ...

@final
class RunOfAnotherDefinition(_RetryAfterCallChange):
    """The ref names a run of another definition, or of the other workflow form (`found`)."""
    @property
    def code(self) -> Literal[ReasonCode.RUN_OF_ANOTHER_DEFINITION]: ...
    @property
    def found(self) -> NamedTarget: ...

@final
class RunAlreadyEnded(_RetryNever):
    """The run has ended. The one name for an ended run, for commands and signals alike."""
    @property
    def code(self) -> Literal[ReasonCode.RUN_ALREADY_ENDED]: ...
    @property
    def end(self) -> RunEndKind: ...
    @property
    def ended_at(self) -> datetime: ...

@final
class SignalRefusedWorkflowRunEnding(_RetryNever):
    """The workflow run is ending and will never read this signal."""
    @property
    def code(self) -> Literal[ReasonCode.SIGNAL_REFUSED_WORKFLOW_RUN_ENDING]: ...

@final
class SignalBufferFull(_RetryAfterTargetStateChange):
    """The buffer of the run for this signal name is full. Nothing was written."""
    @property
    def code(self) -> Literal[ReasonCode.SIGNAL_BUFFER_FULL]: ...
    @property
    def buffer_limit(self) -> int: ...

@final
class SignalDedupKeyConflict(_RetryAfterCallChange):
    """The run holds a signal with this dedup key and another payload."""
    @property
    def code(self) -> Literal[ReasonCode.SIGNAL_DEDUP_KEY_CONFLICT]: ...
    @property
    def first_sent_at(self) -> datetime: ...

@final
class CommandNotAllowedInState(_RetryAfterTargetStateChange):
    """The current `state` of the run does not allow the command. Nothing was written."""
    @property
    def code(self) -> Literal[ReasonCode.COMMAND_NOT_ALLOWED_IN_STATE]: ...
    @property
    def state(self) -> TaskRunStateCode | WorkflowRunStateCode: ...

@final
class CancelRefusedTaskRunning(_RetryAfterTargetStateChange):
    """The task body runs and the scope is `CancelScope.ONLY_IF_NOT_RUNNING`. Nothing changed."""
    @property
    def code(self) -> Literal[ReasonCode.CANCEL_REFUSED_TASK_RUNNING]: ...

@final
class TaskRunIsStepOfWorkflowRun(_RetryAfterCallChange):
    """The task run is a step of `workflow_run`; command the workflow run."""
    @property
    def code(self) -> Literal[ReasonCode.TASK_RUN_IS_STEP_OF_WORKFLOW_RUN]: ...
    @property
    def workflow_run(self) -> WorkflowRunId: ...

@final
class CommandOnOwnRun(_RetryAfterCallChange):
    """A run cannot command itself; return or end from its body."""
    @property
    def code(self) -> Literal[ReasonCode.COMMAND_ON_OWN_RUN]: ...

@final
class AttemptLostClaim(_RetryNever):
    """Only from `attempt.app`: the attempt that made the call ended or lost its claim before the call committed. Nothing was
    written."""
    @property
    def code(self) -> Literal[ReasonCode.ATTEMPT_LOST_CLAIM]: ...

@final
class NotQuarantined(_RetryNever):
    """`unblock`: the run is not quarantined now."""
    @property
    def code(self) -> Literal[ReasonCode.NOT_QUARANTINED]: ...

@final
class QuarantineNotCurrent(_RetryNever):
    """`unblock`: the quarantine id is no longer current (`current` is the current id, or `None`)."""
    @property
    def code(self) -> Literal[ReasonCode.QUARANTINE_NOT_CURRENT]: ...
    @property
    def current(self) -> QuarantineId | None: ...

@final
class VersionMoveChangesRunLimit(_RetryAfterCallChange):
    """`move_to_version`: the target version declares another run limit."""
    @property
    def code(self) -> Literal[ReasonCode.VERSION_MOVE_CHANGES_RUN_LIMIT]: ...

@final
class VersionMoveDropsBufferedSignal(_RetryAfterCallChange):
    """`move_to_version`: the run buffers `signal`, which the target version does not declare."""
    @property
    def code(self) -> Literal[ReasonCode.VERSION_MOVE_DROPS_BUFFERED_SIGNAL]: ...
    @property
    def signal(self) -> str: ...

@final
class ValueErased(_RetryNever):
    """The stored value was erased (its codec key was destroyed)."""
    @property
    def code(self) -> Literal[ReasonCode.VALUE_ERASED]: ...

@final
class IdRangeClosed(_RetryNever):
    """The id window of this call is closed for new writes."""
    @property
    def code(self) -> Literal[ReasonCode.ID_RANGE_CLOSED]: ...

@final
class BatchItemRefused(_RetryAfterCallChange):
    """Batch item `item` (from 0) failed its check (`cause`), so the batch wrote nothing."""
    @property
    def code(self) -> Literal[ReasonCode.BATCH_ITEM_REFUSED]: ...
    @property
    def item(self) -> int: ...
    @property
    def cause(self) -> InvalidCall: ...

@final
class BatchItemKeyConflict(_RetryAfterCallChange):
    """The key of batch item `item` (from 0) names a run of another request (`existing`), so the batch wrote
    nothing."""
    # A sibling of BatchItemRefused; KeyConflict is an outcome, never a reason inside BatchItemRefused.cause.
    @property
    def code(self) -> Literal[ReasonCode.BATCH_ITEM_KEY_CONFLICT]: ...
    @property
    def item(self) -> int: ...
    @property
    def existing(self) -> TaskRunId | WorkflowRunId: ...

@final
class BatchItemRunLimitFull(_RetryAfterTargetStateChange):
    """Batch item `item` (from 0) met a full `REFUSE` run limit (`limit`), so the batch wrote nothing."""
    @property
    def code(self) -> Literal[ReasonCode.BATCH_ITEM_RUN_LIMIT_FULL]: ...
    @property
    def item(self) -> int: ...
    @property
    def limit(self) -> str: ...

@final
class RepeatRefusedFirstCallNotCommitted(_RetryNever):
    """`app.repeat`: the first call did not commit and its id window is closed. Make a new call."""
    @property
    def code(self) -> Literal[ReasonCode.REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED]: ...

@final
class RerunSourceIsChild(_RetryAfterCallChange):
    """`rerun`: the source is a child workflow run; rerun its `root`."""
    @property
    def code(self) -> Literal[ReasonCode.RERUN_SOURCE_IS_CHILD]: ...
    @property
    def root(self) -> WorkflowRunId: ...

@final
class RerunRefusedSourceCompleted(_RetryNever):
    """`rerun`: the source run completed; only a failed, cancelled or deadline-passed run can be rerun."""
    @property
    def code(self) -> Literal[ReasonCode.RERUN_REFUSED_SOURCE_COMPLETED]: ...

@final
class RerunRefusedSourceNotEnded(_RetryAfterTargetStateChange):
    """`rerun`: the source run has not ended yet."""
    @property
    def code(self) -> Literal[ReasonCode.RERUN_REFUSED_SOURCE_NOT_ENDED]: ...

@final
class KeyRunEnding(_RetryAfterTargetStateChange):
    """`signal_or_start`: the run of the key (`run_id`) is ending."""
    @property
    def code(self) -> Literal[ReasonCode.KEY_RUN_ENDING]: ...
    @property
    def run_id(self) -> WorkflowRunId: ...

@final
class KeyRunEndedInsideWindow(_RetryAfterTargetStateChange):
    """`signal_or_start`: the key names `ended_run`; a new run can start after `window_ends_at`."""
    @property
    def code(self) -> Literal[ReasonCode.KEY_RUN_ENDED_INSIDE_WINDOW]: ...
    @property
    def ended_run(self) -> WorkflowRunId: ...
    @property
    def window_ends_at(self) -> datetime: ...

@final
class KeyRunEndedKeyKeptForever(_RetryAfterCallChange):
    """`signal_or_start`: `Once.forever(key)` keeps the key, and the key names `ended_run`. Only another key can
    start a run."""
    @property
    def code(self) -> Literal[ReasonCode.KEY_RUN_ENDED_KEY_KEPT_FOREVER]: ...
    @property
    def ended_run(self) -> WorkflowRunId: ...

@final
class TokenOfAnotherRun(_RetryAfterCallChange):
    """The `ChangeToken` belongs to another run."""
    @property
    def code(self) -> Literal[ReasonCode.TOKEN_OF_ANOTHER_RUN]: ...

@final
class WaitTargetRunsInsideWakeUp(_RetryAfterCallChange):
    """`ChangeOf`: the target task run is an inline or database step that runs inside a wake-up."""
    @property
    def code(self) -> Literal[ReasonCode.WAIT_TARGET_RUNS_INSIDE_WAKE_UP]: ...

@final
class NewSegmentWithOpenSteps(_RetryAfterCallChange):
    """`new_segment`: `open_steps` steps or children are still open."""
    @property
    def code(self) -> Literal[ReasonCode.NEW_SEGMENT_WITH_OPEN_STEPS]: ...
    @property
    def open_steps(self) -> int: ...

@final
class FireTimeTakenByAnotherRun(_RetryAfterCallChange):
    """`schedules.fire`: another run (`run_id`) holds this fire time."""
    @property
    def code(self) -> Literal[ReasonCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN]: ...
    @property
    def run_id(self) -> TaskRunId | WorkflowRunId: ...

@final
class ScheduleOwnedByCode(_RetryAfterCallChange):
    """`schedules.change`, `remove`: the schedule is owned by code (`Definitions.schedules`); change it in code."""
    @property
    def code(self) -> Literal[ReasonCode.SCHEDULE_OWNED_BY_CODE]: ...

@final
class ScheduleWasRemoved(_RetryNever):
    """The schedule was removed and will never fire again."""
    @property
    def code(self) -> Literal[ReasonCode.SCHEDULE_WAS_REMOVED]: ...

@final
class StepNotInGraph(_RetryNever):
    """The built graph of the run has no node with this id."""
    @property
    def code(self) -> Literal[ReasonCode.STEP_NOT_IN_GRAPH]: ...

@final
class StepNotRecordedYet(_RetryAfterTargetStateChange):
    """The durable function has not recorded a step with this number yet."""
    @property
    def code(self) -> Literal[ReasonCode.STEP_NOT_RECORDED_YET]: ...

@final
class GraphNotBuiltYet(_RetryAfterTargetStateChange):
    """The graph waits for its first wake-up to build its nodes."""
    @property
    def code(self) -> Literal[ReasonCode.GRAPH_NOT_BUILT_YET]: ...

@final
class FeedGap(_RetryAfterCallChange):
    """`feed.acknowledge_and_read`: retention dropped unread events; resume from `lowest_position`."""
    @property
    def code(self) -> Literal[ReasonCode.FEED_GAP]: ...
    @property
    def lowest_position(self) -> FeedPosition: ...

@final
class FeedReaderNotRegistered(_RetryAfterTargetStateChange):
    """No feed reader has this name."""
    @property
    def code(self) -> Literal[ReasonCode.FEED_READER_NOT_REGISTERED]: ...

@final
class FeedPositionAheadOfReader(_RetryAfterCallChange):
    """`feed.acknowledge_and_read`: `acknowledge_to` is a position that the feed does not have: past its last event, or past the last event of
    its group (a position of another database, or one saved before a restore)."""
    @property
    def code(self) -> Literal[ReasonCode.FEED_POSITION_AHEAD_OF_READER]: ...

@final
class WorkerNotFound(_RetryNever):
    """No worker has this id."""
    @property
    def code(self) -> Literal[ReasonCode.WORKER_NOT_FOUND]: ...

@final
class WorkerAlreadyDeclaredDead(_RetryNever):
    """The worker was declared dead at `dead_at`; recovery took over its work."""
    @property
    def code(self) -> Literal[ReasonCode.WORKER_ALREADY_DECLARED_DEAD]: ...
    @property
    def dead_at(self) -> datetime: ...

@final
class ItemLimitReached(_RetryAfterCallChange):
    """Test runtime: `run_until_idle` ran `items` items and work is still due."""
    @property
    def code(self) -> Literal[ReasonCode.ITEM_LIMIT_REACHED]: ...
    @property
    def items(self) -> int: ...

# --- The reasons of NotCompleted: a step, a node or a run ended with no output and no declared error

@final
@dataclass(frozen=True)
class ReturnedDeclaredError:
    """A declared error that a body returned, left encoded: its code and its encoded data."""
    code: str
    data: EncodedValue

@final
@dataclass(frozen=True)
class FailedOutcome:
    """A failed outcome that a body returned: the reason code of the failed outcome (never FAILED_OUTCOME_RETURNED)
    and the text of the reason."""
    code: AnyCode
    detail: str | None

@final
@dataclass(frozen=True)
class FailedOutcomeWithCause:
    """A failed outcome whose own code is FAILED_OUTCOME_RETURNED: its text and the nested returned outcome."""
    detail: str | None
    cause: ReturnedOutcome

type ReturnedOutcome = ReturnedDeclaredError | FailedOutcome | FailedOutcomeWithCause
"""The outcome that a body returned in a FAILED_OUTCOME_RETURNED end."""

@final
class BuiltInFailure[C: BuiltInCode | WorkflowFailureCause = BuiltInCode | WorkflowFailureCause](_RetryNeverNoMessage):
    """The run failed with a Perennial cause (a built-in code, or a workflow failure cause). Its code is never
    `FAILED_OUTCOME_RETURNED`: that code is `FailedOutcomeReturned`."""
    @property
    def code(self) -> C: ...
    @property
    def ended_at(self) -> datetime: ...

@final
class FailedOutcomeReturned(_RetryNeverNoMessage):
    """The body returned the failed outcome of one of its calls. Its fixed code is `FAILED_OUTCOME_RETURNED` and
    `cause` is the typed returned outcome. No other reason has this field."""
    @property
    def code(self) -> Literal[BuiltInCode.FAILED_OUTCOME_RETURNED]: ...
    @property
    def ended_at(self) -> datetime: ...
    @property
    def cause(self) -> ReturnedOutcome: ...

@final
class Cancelled[C: CancelCause = CancelCause](_RetryNever):
    """The run ended cancelled. Work done before stays done; Perennial undoes nothing."""
    @property
    def code(self) -> C: ...
    @property
    def ended_at(self) -> datetime: ...

@final
class DeadlinePassed[C: DeadlineCause = DeadlineCause](_RetryNever):
    """The deadline of the run passed before it ended."""
    @property
    def code(self) -> C: ...
    @property
    def ended_at(self) -> datetime: ...

@final
class EndJoinNotMet(_RetryNever):
    """Graph run: every node ended and `completes_when` did not hold. `not_completed` lists up to 100 needed node
    ids; `total` counts them all."""
    @property
    def code(self) -> Literal[ReasonCode.END_JOIN_NOT_MET]: ...
    @property
    def not_completed(self) -> tuple[str, ...]: ...
    @property
    def total(self) -> int: ...
    @property
    def ended_at(self) -> datetime: ...

@final
class NodeSkipped(_RetryNever):
    """Graph node: the node never ran because its `waits_for` join could no longer hold."""
    @property
    def code(self) -> Literal[ReasonCode.NODE_SKIPPED]: ...
    @property
    def node(self) -> str: ...

@final
class ChildStepKeptRunning(_RetryNever):
    """Child workflow step: the parent run ended and left the child run (`ChildAtParentEnd.KEEP_RUNNING`), which
    keeps running."""
    @property
    def code(self) -> Literal[ReasonCode.CHILD_STEP_KEPT_RUNNING]: ...
    @property
    def child(self) -> WorkflowRunId: ...
    @property
    def parent_ended_at(self) -> datetime: ...

type RunEndReason = (
    BuiltInFailure | FailedOutcomeReturned | Cancelled | DeadlinePassed | EndJoinNotMet | NodeSkipped | ChildStepKeptRunning
)
"""The reasons that `NotCompleted` can carry."""

