//! The requests of the creating calls on the wire: the members of `args`, as
//! v9 states the call arguments, with the facts of the definition that the
//! host client resolves (the queue, the attempts, the run limit and the
//! retention of the run).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::outbox::RunDefinition;
use crate::broker::registries::WorkflowForm;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, DEDUP_KEY_PLAIN_MAXIMUM, MATCH_KEY_PLAIN_MAXIMUM, MAX_ATTEMPTS_MAX,
    MAX_ATTEMPTS_MIN, QUEUE_NAME_MAX_BYTES, TEXT_FORM_MAX_DEFERRED_CALL,
};
use crate::core::history::identity::keys::IDEMPOTENCY_KEY_MAX_BYTES;
use crate::core::workflow::definition::{
    MAX_WAKE_UP_PRIORITY, MAX_WORKFLOW_VERSION, MIN_WAKE_UP_PRIORITY, MIN_WORKFLOW_VERSION,
};
use crate::operations::commands::OperatorReason;
use crate::operations::sends::keyed::{TaskRunForKey, WorkflowRunForKey};
use crate::operations::wire::families::sends::values::{
    CallerTrace, DueWire, OnceWire, PayloadWire, RetentionWire, RunLimitWire, TaskDeadlineWire,
    TraceWire, WorkflowDeadlineWire,
};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Int, Items, Text, UserJson};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{
    CallField, KeyText, NameKind, RegisteredName, RunId, SubjectTarget, TaskRunId, TextHasNul,
    WorkflowRunId,
};
use crate::wire_request;
use crate::workflow_engine::signals::SIGNAL_NAME_MAXIMUM;
use serde_json::Value;

/// The highest priority of a task run (v9: "priority 1 is the highest (1 to
/// 100)"). The core states this bound only as a literal of its send check.
pub const TASK_PRIORITY_HIGHEST: i64 = 1;
/// The lowest priority of a task run.
pub const TASK_PRIORITY_LOWEST: i64 = 100;

/// The attempts of a task run: [`MAX_ATTEMPTS_MIN`] to [`MAX_ATTEMPTS_MAX`].
pub type MaxAttempts = Int<{ MAX_ATTEMPTS_MIN as i64 }, { MAX_ATTEMPTS_MAX as i64 }>;
/// The priority of a task run.
pub type TaskPriority = Int<TASK_PRIORITY_HIGHEST, TASK_PRIORITY_LOWEST>;
/// The wake-up priority of a workflow run.
pub type WakeUpPriority = Int<{ MIN_WAKE_UP_PRIORITY as i64 }, { MAX_WAKE_UP_PRIORITY as i64 }>;
/// The version of a workflow.
pub type WorkflowVersion = Int<{ MIN_WORKFLOW_VERSION as i64 }, { MAX_WORKFLOW_VERSION as i64 }>;

/// The task of a send: v9 `task`. The queue, the priority and the attempts
/// that a call does not name are the ones that the registry holds for the task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskTarget {
    pub name: RegisteredName,
}

wire_request!(TaskTarget {
    name: RegisteredName => CallField::Task,
});

/// The queue that a send names. No deployment registers a name above
/// [`QUEUE_NAME_MAX_BYTES`] bytes, so the reader takes such a text, and the read
/// of the registry refuses it with `QUEUE_NOT_REGISTERED`, as every other name
/// that is not registered. A call for an app outbox reads no registry: its
/// prepare step refuses the text with `QUEUE_NAME_INVALID`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueOption(pub String);

impl WireShape for QueueOption {
    const SHAPE: WireType = <Text<QUEUE_NAME_MAX_BYTES> as WireShape>::SHAPE;
}

impl ReadWire for QueueOption {
    /// Errors: `TEXT_HAS_NUL` for a NUL character.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        TextHasNul::check(text)
            .map(|()| Self(text.to_owned()))
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for QueueOption {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.clone())
    }
}

impl From<QueueOption> for String {
    fn from(queue: QueueOption) -> Self {
        queue.0
    }
}

/// One task run to send: the v9 `input`, `key`, `deadline`, `delay`,
/// `priority` (none: the priority of the queue that the run goes to), `queue`
/// (none: the queue of the task) and `retention` (the task's retention when
/// the call names none; left out when sending a task that is not queued, so
/// the core refuses it with `TASK_NOT_QUEUED` before any retention lookup),
/// the run limit that the task declares, the send time and the run id that the
/// client minted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskItem {
    pub input: UserJson,
    pub priority: Option<TaskPriority>,
    pub queue: Option<QueueOption>,
    pub retention: Option<RetentionWire>,
    pub due: DueWire,
    pub deadline: Option<TaskDeadlineWire>,
    pub key: Option<OnceWire>,
    pub run_limit: Option<RunLimitWire>,
    pub sent_at: Option<DateTime<Utc>>,
    pub run: Option<TaskRunId>,
}

wire_request!(TaskItem {
    input: UserJson => CallField::Input,
    priority: Option<TaskPriority> => CallField::Priority,
    queue: Option<QueueOption> => CallField::Queue,
    retention: Option<RetentionWire> => CallField::Retention,
    due: DueWire => CallField::Delay,
    deadline: Option<TaskDeadlineWire> => CallField::Deadline,
    key: Option<OnceWire> => CallField::Key,
    run_limit: Option<RunLimitWire> => CallField::Task,
    sent_at: Option<DateTime<Utc>> => CallField::Delay,
    run: Option<TaskRunId> => CallField::Run,
});

/// The request of `send_task` (v9 `send`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendTaskRequest {
    pub task: TaskTarget,
    pub trace: Option<TraceWire>,
    pub item: TaskItem,
}

wire_request!(SendTaskRequest {
    task: TaskTarget => CallField::Task,
    trace: CallerTrace => CallField::Input,
    item: TaskItem => CallField::Input,
});

/// The request of `send_task_batch` (v9 `send_batch`): one task, 1 to
/// [`BATCH_ITEM_MAXIMUM`] items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendTaskBatchRequest {
    pub task: TaskTarget,
    pub trace: Option<TraceWire>,
    pub items: Items<TaskItem, BATCH_ITEM_MAXIMUM>,
}

wire_request!(SendTaskBatchRequest {
    task: TaskTarget => CallField::Task,
    trace: CallerTrace => CallField::Input,
    items: Items<TaskItem, BATCH_ITEM_MAXIMUM> => CallField::Items,
});

/// The workflow of a start: v9 `workflow`, its name, its version and its form
/// (a durable function or a graph). The client states all three from its typed
/// definition; the core stores them in the call that it holds and does not read
/// the registry to find them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowTarget {
    pub name: RegisteredName,
    pub version: WorkflowVersion,
    pub form: WorkflowForm,
}

wire_request!(WorkflowTarget {
    name: RegisteredName => CallField::Workflow,
    version: WorkflowVersion => CallField::Version,
    form: WorkflowForm => CallField::Workflow,
});

impl WorkflowTarget {
    /// The definition that the runs of a call to this workflow have. Pure.
    pub(crate) fn definition(&self) -> RunDefinition {
        RunDefinition::Workflow {
            workflow_name: self.name.as_str().to_owned(),
            version: super::build::narrow(self.version.0),
            form: self.form,
        }
    }
}

/// One workflow run to start: the v9 `input`, `key`, `deadline`, `delay`,
/// `priority` (none: the version's wake-up priority) and `retention` (none:
/// the version's registered retention class), the run limit that the workflow
/// declares, the start time and the run id that the client minted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowItem {
    pub input: UserJson,
    pub priority: Option<WakeUpPriority>,
    pub retention: Option<RetentionWire>,
    pub due: DueWire,
    pub deadline: WorkflowDeadlineWire,
    pub key: Option<OnceWire>,
    pub run_limit: Option<RunLimitWire>,
    pub started_at: Option<DateTime<Utc>>,
    pub run: Option<WorkflowRunId>,
}

wire_request!(WorkflowItem {
    input: UserJson => CallField::Input,
    priority: Option<WakeUpPriority> => CallField::Priority,
    retention: Option<RetentionWire> => CallField::Retention,
    due: DueWire => CallField::Delay,
    deadline: WorkflowDeadlineWire => CallField::Deadline,
    key: Option<OnceWire> => CallField::Key,
    run_limit: Option<RunLimitWire> => CallField::Workflow,
    started_at: Option<DateTime<Utc>> => CallField::Delay,
    run: Option<WorkflowRunId> => CallField::Run,
});

/// The request of `start_workflow` (v9 `start`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartWorkflowRequest {
    pub workflow: WorkflowTarget,
    pub trace: Option<TraceWire>,
    pub item: WorkflowItem,
}

wire_request!(StartWorkflowRequest {
    workflow: WorkflowTarget => CallField::Workflow,
    trace: CallerTrace => CallField::Input,
    item: WorkflowItem => CallField::Input,
});

/// The request of `start_workflow_batch` (v9 `start_batch`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartWorkflowBatchRequest {
    pub workflow: WorkflowTarget,
    pub trace: Option<TraceWire>,
    pub items: Items<WorkflowItem, BATCH_ITEM_MAXIMUM>,
}

wire_request!(StartWorkflowBatchRequest {
    workflow: WorkflowTarget => CallField::Workflow,
    trace: CallerTrace => CallField::Input,
    items: Items<WorkflowItem, BATCH_ITEM_MAXIMUM> => CallField::Items,
});

/// The request of `rerun_task_run` (v9 `rerun` and `rerun_keyed` of a task
/// run): the source, the reason and the key. The new run keeps the run limit
/// and the retention class of the source, or takes the class of the task when
/// the source is a step run or a hook run. The build reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerunTaskRunRequest {
    pub source: TaskRunId,
    pub reason: OperatorReason,
    pub key: Option<OnceWire>,
    pub trace: Option<TraceWire>,
    pub run: Option<TaskRunId>,
    /// The task that the client's ref names; `None` for a ref made from an id.
    /// A source of another task is refused (`RunOfAnotherDefinition`). For an
    /// outbox rerun it is also the app's list check and the deferred call
    /// definition.
    pub task: Option<RegisteredName>,
}

wire_request!(RerunTaskRunRequest {
    source: TaskRunId => CallField::Source,
    reason: OperatorReason => CallField::Reason,
    key: Option<OnceWire> => CallField::Key,
    trace: CallerTrace => CallField::Reason,
    run: Option<TaskRunId> => CallField::Run,
    task: Option<RegisteredName> => CallField::Task,
});

/// The request of `rerun_workflow_run` (v9 `rerun` and `rerun_keyed` of a
/// workflow run). `run`: the id of the new run, which is also the id of the
/// operator command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RerunWorkflowRunRequest {
    pub source: WorkflowRunId,
    pub reason: OperatorReason,
    pub key: Option<OnceWire>,
    pub trace: Option<TraceWire>,
    pub run: Option<WorkflowRunId>,
    /// The workflow that the client's ref names; `None` for a ref made from an
    /// id. A source of another workflow is refused (`RunOfAnotherDefinition`).
    /// For an outbox rerun it is also the app's list check and the deferred
    /// call definition.
    pub workflow: Option<WorkflowTarget>,
    /// The workflow form from the caller's ref type when `workflow` is absent
    /// (an id-only run ref). Carries `Graph` or `DurableFunction` so an app
    /// outbox rerun preserves the ref's form while the relay locates by id.
    pub form: Option<WorkflowForm>,
}

wire_request!(RerunWorkflowRunRequest {
    source: WorkflowRunId => CallField::Source,
    reason: OperatorReason => CallField::Reason,
    key: Option<OnceWire> => CallField::Key,
    trace: CallerTrace => CallField::Reason,
    run: Option<WorkflowRunId> => CallField::Run,
    workflow: Option<WorkflowTarget> => CallField::Workflow,
    form: Option<WorkflowForm> => CallField::Workflow,
});

/// The signal of a call: v9 `payload` (its declared name and its value),
/// `match_key` and `dedup_key`, and the request id that the client minted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalWire {
    pub name: Text<SIGNAL_NAME_MAXIMUM>,
    pub payload: PayloadWire,
    pub match_key: Option<Text<MATCH_KEY_PLAIN_MAXIMUM>>,
    pub dedup_key: Option<Text<DEDUP_KEY_PLAIN_MAXIMUM>>,
}

wire_request!(SignalWire {
    name: Text<SIGNAL_NAME_MAXIMUM> => CallField::Payload,
    payload: PayloadWire => CallField::Payload,
    match_key: Option<Text<MATCH_KEY_PLAIN_MAXIMUM>> => CallField::MatchKey,
    dedup_key: Option<Text<DEDUP_KEY_PLAIN_MAXIMUM>> => CallField::DedupKey,
});

/// The signal of a call whose lost reply only its dedup key repairs: as
/// [`SignalWire`], and the dedup key is required.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupedSignalWire {
    pub name: Text<SIGNAL_NAME_MAXIMUM>,
    pub payload: PayloadWire,
    pub match_key: Option<Text<MATCH_KEY_PLAIN_MAXIMUM>>,
    pub dedup_key: Text<DEDUP_KEY_PLAIN_MAXIMUM>,
}

wire_request!(DedupedSignalWire {
    name: Text<SIGNAL_NAME_MAXIMUM> => CallField::Payload,
    payload: PayloadWire => CallField::Payload,
    match_key: Option<Text<MATCH_KEY_PLAIN_MAXIMUM>> => CallField::MatchKey,
    dedup_key: Text<DEDUP_KEY_PLAIN_MAXIMUM> => CallField::DedupKey,
});

/// The request of `signal_workflow` (v9 `signal`): the run, the workflow that
/// the caller's ref names, the signal and the request id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalWorkflowRequest {
    pub run: WorkflowRunId,
    /// The workflow that the caller's ref names, or `None` when the ref was made from an id alone.
    pub workflow: Option<RegisteredName>,
    pub signal: SignalWire,
    pub request: Option<Uuid>,
}

wire_request!(SignalWorkflowRequest {
    run: WorkflowRunId => CallField::Run,
    workflow: Option<RegisteredName> => CallField::Run,
    signal: SignalWire => CallField::Payload,
    request: Option<Uuid> => CallField::Run,
});

/// The request of `signal_or_start_workflow` (`signal_or_start` of the app and
/// of the app of a task attempt): as [`SignalOrStartWorkflowRequest`], and the
/// dedup key of the signal is required, so the same call again is safe after
/// every lost reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupedSignalOrStartRequest {
    pub workflow: WorkflowTarget,
    pub trace: Option<TraceWire>,
    pub item: WorkflowItem,
    pub signal: DedupedSignalWire,
}

wire_request!(DedupedSignalOrStartRequest {
    workflow: WorkflowTarget => CallField::Workflow,
    trace: CallerTrace => CallField::Input,
    item: WorkflowItem => CallField::Input,
    signal: DedupedSignalWire => CallField::Payload,
});

impl DedupedSignalOrStartRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::named(NameKind::Workflow, &self.workflow.name)
    }
}

impl From<DedupedSignalOrStartRequest> for SignalOrStartWorkflowRequest {
    fn from(request: DedupedSignalOrStartRequest) -> Self {
        Self {
            workflow: request.workflow,
            trace: request.trace,
            item: request.item,
            signal: SignalWire {
                name: request.signal.name,
                payload: request.signal.payload,
                match_key: request.signal.match_key,
                dedup_key: Some(request.signal.dedup_key),
            },
        }
    }
}

/// A `signal_or_start` whose dedup key is optional (in a caller's
/// transaction the commit decides whether the call exists): the start (its
/// `key` is required) and the signal. The id of the new run is the request id
/// of the signal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalOrStartWorkflowRequest {
    pub workflow: WorkflowTarget,
    pub trace: Option<TraceWire>,
    pub item: WorkflowItem,
    pub signal: SignalWire,
}

wire_request!(SignalOrStartWorkflowRequest {
    workflow: WorkflowTarget => CallField::Workflow,
    trace: CallerTrace => CallField::Input,
    item: WorkflowItem => CallField::Input,
    signal: SignalWire => CallField::Payload,
});

impl WireShape for KeyText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: IDEMPOTENCY_KEY_MAX_BYTES,
    };
}

impl ReadWire for KeyText {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        KeyText::new(from.text()?.to_owned())
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for KeyText {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}

wire_request!(TaskRunForKey {
    task: RegisteredName => CallField::Task,
    key: KeyText => CallField::Key,
});

wire_request!(WorkflowRunForKey {
    workflow: RegisteredName => CallField::Workflow,
    key: KeyText => CallField::Key,
});

/// The request of `call_answer`: the text form of the deferred call
/// (`DeferredCall.to_text()`), at most [`TEXT_FORM_MAX_DEFERRED_CALL`] bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallAnswerRequest {
    pub call: Text<TEXT_FORM_MAX_DEFERRED_CALL>,
}

wire_request!(CallAnswerRequest {
    call: Text<TEXT_FORM_MAX_DEFERRED_CALL> => CallField::Call,
});

/// What a refusal of a send names before the build mints a run id: the task
/// or the workflow of the call, or the source run of a rerun, or the run of a
/// signal.
impl SendTaskRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::named(NameKind::Task, &self.task.name)
    }
}

impl SendTaskBatchRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::named(NameKind::Task, &self.task.name)
    }
}

impl RerunTaskRunRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.source))
    }
}

impl StartWorkflowRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::named(NameKind::Workflow, &self.workflow.name)
    }
}

impl StartWorkflowBatchRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::named(NameKind::Workflow, &self.workflow.name)
    }
}

impl RerunWorkflowRunRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.source))
    }
}

impl SignalWorkflowRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }
}

impl SignalOrStartWorkflowRequest {
    pub fn subject_target(&self) -> SubjectTarget {
        SubjectTarget::named(NameKind::Workflow, &self.workflow.name)
    }
}
