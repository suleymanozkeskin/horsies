//! The members of each context call: one record for each request type of
//! [`ContextCall`], mirroring its core type field for field, with the
//! conversion into it.
//!
//! Every user value (an input, a payload, a published or replied value) is a
//! `UserJson` slot. The bounds that the engine checks (a sleep above zero, the
//! counts of `stop_steps` and of a wait, the end hooks of a step) stay with the
//! engine, so a call over them answers what the typed method answers.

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

use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, HOOKS_PER_SUBJECT_MAXIMUM, QUEUE_NAME_MAX_BYTES, STOP_STEPS_MAXIMUM,
    WAIT_MEMBER_MAXIMUM, WORKFLOW_DEFINITION_LIST_MAXIMUM,
};
use crate::core::history::enqueue::{OptionSource, TaskSendItem};
use crate::host::hosted_steps::{DatabaseStepCall, InlineStepCall, StepTxToken};
use crate::host::step_statements::StepStatement;
use crate::operations::commands::OperatorReason;
use crate::operations::wire::context::members::{
    CancelScopeWire, ChildAtParentEndWire, HandleWire, MatchKeyWire, NameText, OtherMembersWire,
    ReceivedSignalWire, RunLocationWire, TaskLocationWire, TimerWire,
};
use crate::operations::wire::context::request_members::{
    CallerTrace, ChildDeadlineWire, CommandActionWire, ComputedWire, DedupWire, DueWire,
    DurationMicros, ExpectedWorkflowWire, HookTargetWire, OnceWire, PlainTextSlot, ReadTargetWire,
    ReadWhatWire, RefDefinitionWire, RetryWire, SignalArrivalWire, SignalNameText,
    StartDeadlineWire, StepDatumWire, TaskDeadlineWire, WaitMemberWire, WaitUntilWire,
};
use crate::operations::wire::context::scalars::{
    Count, EngineList, SlotNumber, Small, StepPriority,
};
use crate::operations::wire::context::STEP_STATEMENT_PARAMS_MAXIMUM;
use crate::operations::wire::families::sends::values::{RetentionWire, RunLimitWire};
use crate::operations::wire::scalars::{Decimal, Items, KeyTextWire, Text, UserJson};
use crate::workflow_engine::durable::database_step::DatabaseStepConfig;
use crate::workflow_engine::durable::recorded_calls::DurableSignalOrStartRequest;
use crate::workflow_engine::durable::{
    CallCandidates, DurableChildRequest, DurableSleepRequest, DurableTaskBatch,
    DurableTaskBatchItem, DurableTaskRequest, InlineStepConfig,
};
use crate::workflow_engine::signals::SignalSendRequest;
use crate::workflow_engine::start::{ChildRunDeadline, WorkflowStartItem};

/// The name of a queue.
pub type QueueText = Text<QUEUE_NAME_MAX_BYTES>;
/// The names of the definitions that a step or child call can start: at most as
/// many as a version can list.
pub type Candidates = Items<NameText, WORKFLOW_DEFINITION_LIST_MAXIMUM>;
/// The end hooks of a step: the engine checks their count.
pub type EndHooks = EngineList<HookTargetWire, HOOKS_PER_SUBJECT_MAXIMUM>;

/// The plain inputs of the end hooks of a step.
fn hook_specs(hooks: EndHooks) -> Vec<crate::broker::registries::HookTargetSpec> {
    hooks.0.into_iter().map(Into::into).collect()
}

/// The candidates that a call declares.
fn candidates_of(among: Option<Candidates>) -> CallCandidates {
    among.map_or(CallCandidates::NotDeclared, |names| {
        CallCandidates::Among(names.0.into_iter().map(|name| name.0).collect())
    })
}

context_record! {
    /// A call with no members (`record_begin`, `now`, `new_id`).
    pub struct EmptyCall {}
}

context_record! {
    /// A task step (`run_step`, `start_step`): [`DurableTaskRequest`].
    pub struct TaskStepCall {
        task_name: NameText => Task,
        plain_input: UserJson => Input,
        queue_override: Option<QueueText>,
        priority_override: Option<StepPriority> => Priority,
        /// The plain canonical JSON of the key value of a run limit keyed by
        /// an input field, as a send carries it; `null` for another limit.
        limit_key: Option<KeyTextWire> => Input,
        end_hooks: EndHooks => EndHooks,
        deadline: Option<TaskDeadlineWire> => StartBy,
        /// The names of the definitions that the call can start, as it declares
        /// them; `null` for a call that declares none.
        among: Option<Candidates>,
    }
}

impl From<TaskStepCall> for DurableTaskRequest {
    fn from(call: TaskStepCall) -> Self {
        Self {
            task_name: call.task_name.0,
            plain_input: call.plain_input.into_bytes(),
            queue_override: call.queue_override.map(String::from),
            priority_override: call.priority_override.map(|priority| priority.0),
            limit_key_json: call.limit_key.map(|key| key.0),
            end_hooks: hook_specs(call.end_hooks),
            deadline: call.deadline.map(Into::into),
            candidates: candidates_of(call.among),
        }
    }
}

context_record! {
    /// One item of [`StartStepsCall`]: the members of a task step that can differ
    /// between the steps of one task, as in [`TaskStepCall`].
    pub struct StepItemWire {
        plain_input: UserJson => Input,
        priority_override: Option<StepPriority> => Priority,
        limit_key: Option<KeyTextWire> => Input,
        end_hooks: EndHooks => EndHooks,
        deadline: Option<TaskDeadlineWire> => StartBy,
    }
}

impl From<StepItemWire> for DurableTaskBatchItem {
    fn from(item: StepItemWire) -> Self {
        Self {
            plain_input: item.plain_input.into_bytes(),
            priority_override: item.priority_override.map(|priority| priority.0),
            limit_key_json: item.limit_key.map(|key| key.0),
            end_hooks: hook_specs(item.end_hooks),
            deadline: item.deadline.map(Into::into),
        }
    }
}

context_record! {
    /// Many queued steps of one task (`start_steps`): [`DurableTaskBatch`]. The engine
    /// checks the counts.
    pub struct StartStepsCall {
        task_name: NameText => Task,
        items: EngineList<StepItemWire, BATCH_ITEM_MAXIMUM> => Items,
        /// The items of the same list that the client gives in later calls.
        items_after: Count => Items,
        /// The names of the definitions that the call can start, as it declares
        /// them; `null` for a call that declares none.
        among: Option<Candidates>,
    }
}

impl From<StartStepsCall> for DurableTaskBatch {
    fn from(call: StartStepsCall) -> Self {
        Self {
            task_name: call.task_name.0,
            items: call.items.0.into_iter().map(Into::into).collect(),
            items_after: call.items_after.0,
            candidates: candidates_of(call.among),
        }
    }
}

context_record! {
    /// The wait for a started step (`await_step`).
    pub struct AwaitStepCall {
        handle: HandleWire => Step,
    }
}

context_record! {
    /// The config of an inline step: [`InlineStepConfig`].
    pub struct InlineConfigWire {
        retry: RetryWire,
        attempt_timeout: Option<DurationMicros>,
        stored_value_limit: Count,
    }
}

context_record! {
    /// An inline step of a registered task body (`run_inline_step`):
    /// [`InlineStepCall`].
    pub struct InlineStepCallWire {
        task_name: NameText => Task,
        plain_input: UserJson => Input,
        config: InlineConfigWire,
        end_hooks: EndHooks => EndHooks,
        /// The names of the definitions that the call can start, as it declares
        /// them; `null` for a call that declares none.
        among: Option<Candidates>,
    }
}

impl From<InlineStepCallWire> for InlineStepCall {
    fn from(call: InlineStepCallWire) -> Self {
        Self {
            task_name: call.task_name.0,
            plain_input: call.plain_input.into_bytes(),
            config: InlineStepConfig {
                retry: call.config.retry.into(),
                attempt_timeout: call.config.attempt_timeout.map(|timeout| timeout.0),
                stored_value_limit: call.config.stored_value_limit.0,
                candidates: candidates_of(call.among),
            },
            end_hooks: hook_specs(call.end_hooks),
        }
    }
}

context_record! {
    /// The config of a database step: [`DatabaseStepConfig`].
    pub struct DatabaseConfigWire {
        retry: RetryWire,
        step_timeout: Option<DurationMicros>,
        stored_value_limit: Count,
    }
}

context_record! {
    /// A database step of a registered database step body
    /// (`run_database_step`): [`DatabaseStepCall`].
    pub struct DatabaseStepCallWire {
        task_name: NameText => Task,
        plain_input: UserJson => Input,
        config: DatabaseConfigWire,
        end_hooks: EndHooks => EndHooks,
        /// The names of the definitions that the call can start, as it declares
        /// them; `null` for a call that declares none.
        among: Option<Candidates>,
    }
}

impl From<DatabaseStepCallWire> for DatabaseStepCall {
    fn from(call: DatabaseStepCallWire) -> Self {
        Self {
            task_name: call.task_name.0,
            plain_input: call.plain_input.into_bytes(),
            config: DatabaseStepConfig {
                retry: call.config.retry.into(),
                step_timeout: call.config.step_timeout.map(|timeout| timeout.0),
                stored_value_limit: call.config.stored_value_limit.0,
                candidates: candidates_of(call.among),
            },
            end_hooks: hook_specs(call.end_hooks),
        }
    }
}

context_record! {
    /// One statement of a database step body: [`StepStatement`]. The SQL text
    /// and every text, JSON and bytes parameter cross in raw slots.
    pub struct StatementWire {
        sql: PlainTextSlot,
        params: Items<StepDatumWire, STEP_STATEMENT_PARAMS_MAXIMUM>,
    }
}

context_record! {
    /// A statement on the transaction of the open database step
    /// (`step_statement`). `tx` is the number of the step's token (decimal
    /// text: the core's `u64`).
    pub struct StepStatementCall {
        tx: Decimal<1, { i64::MAX }>,
        statement: StatementWire,
    }
}

impl StepStatementCall {
    /// The token and the statement of the call.
    pub fn into_parts(self) -> (StepTxToken, StepStatement) {
        let statement = StepStatement {
            sql: self.statement.sql.0,
            params: self
                .statement
                .params
                .0
                .into_iter()
                .map(Into::into)
                .collect(),
        };
        (StepTxToken::new(self.tx.0.unsigned_abs()), statement)
    }
}

context_record! {
    /// A child workflow run (`run_child`, `start_child`):
    /// [`DurableChildRequest`].
    pub struct ChildCall {
        workflow_name: NameText => Workflow,
        version: Option<Small>,
        plain_input: UserJson => Input,
        priority_override: Option<StepPriority> => Priority,
        when_parent_ends: ChildAtParentEndWire => WhenParentEnds,
        /// The plain canonical JSON of the key value of a run limit keyed by
        /// an input field, as a send carries it; `null` for another limit.
        limit_key: Option<KeyTextWire> => Input,
        end_hooks: EndHooks => EndHooks,
        deadline: Option<ChildDeadlineWire> => Deadline,
        /// The names of the definitions that the call can start, as it declares
        /// them; `null` for a call that declares none.
        among: Option<Candidates>,
    }
}

impl From<ChildCall> for DurableChildRequest {
    fn from(call: ChildCall) -> Self {
        Self {
            workflow_name: call.workflow_name.0,
            version: call.version.map(|version| version.0),
            plain_input: call.plain_input.into_bytes(),
            priority_override: call.priority_override.map(|priority| priority.0),
            when_parent_ends: call.when_parent_ends.into(),
            limit_key_json: call.limit_key.map(|key| key.0),
            end_hooks: hook_specs(call.end_hooks),
            deadline: call
                .deadline
                .map_or(ChildRunDeadline::OfVersion, Into::into),
            candidates: candidates_of(call.among),
        }
    }
}

context_record! {
    /// A durable sleep (`sleep`): [`DurableSleepRequest`].
    pub struct SleepCall {
        target: TimerWire => Until,
    }
}

impl From<SleepCall> for DurableSleepRequest {
    fn from(call: SleepCall) -> Self {
        Self {
            target: call.target.into(),
        }
    }
}

context_record! {
    /// The stop of open steps (`stop_steps`): the engine checks the count.
    pub struct StopStepsCall {
        handles: EngineList<HandleWire, STOP_STEPS_MAXIMUM> => Pending,
    }
}

context_record! {
    /// The end of a recorded value (`record_finish`): the number of the slot
    /// that `record_begin` answered, and what the compute function did.
    pub struct RecordFinishCall {
        slot: SlotNumber,
        computed: ComputedWire => Value,
    }
}

context_record! {
    /// Whether a patch applies to this run (`patch_applies`).
    pub struct PatchAppliesCall {
        patch_id: NameText => Patch,
    }
}

context_record! {
    /// The publish of a value of the run (`publish`).
    pub struct PublishCall {
        name: NameText => Published,
        plain_value: UserJson => Value,
    }
}

context_record! {
    /// A recorded send of a task run (`send`): [`TaskSendItem`].
    pub struct SendCall {
        task_run_id: Option<Uuid>,
        task_name: NameText => Task,
        queue_override: Option<QueueText>,
        /// The priority that the call names.
        priority_override: Option<StepPriority> => Priority,
        /// The priority of the queue that the run goes to: the priority of a
        /// run whose call names none.
        queue_priority: Small => Priority,
        max_attempts: Small,
        retention: Option<RetentionWire> => Retention,
        plain_input: UserJson => Input,
        due: DueWire => Delay,
        deadline: Option<TaskDeadlineWire> => StartBy,
        once: Option<OnceWire> => Key,
        /// The run limit that the definition of the target declares, in the
        /// form of a send: the core makes its key, with the recording run as
        /// the creating run.
        run_limit: Option<RunLimitWire>,
        trace: CallerTrace,
        sent_at: Option<DateTime<Utc>>,
    }
}

impl SendCall {
    /// Converts this call into a [`TaskSendItem`] with its resolved retention
    /// class id, recorded by the durable run `recording_run` (the creating run
    /// of the sent run).
    pub fn into_item(self, retention_class_id: i16, recording_run: Uuid) -> TaskSendItem {
        TaskSendItem {
            task_run_id: self.task_run_id,
            task_name: self.task_name.0,
            queue_override: self.queue_override.map(String::from),
            priority: self
                .priority_override
                .map_or(self.queue_priority.0, |priority| priority.0),
            priority_source: OptionSource::of(self.priority_override.is_some()),
            max_attempts: self.max_attempts.0,
            retention_class_id,
            retention_source: OptionSource::of(self.retention.is_some()),
            plain_input: self.plain_input.into_bytes(),
            due: self.due.into(),
            deadline: self.deadline.map(Into::into),
            once: self.once.map(Into::into),
            declared_run_limit: self
                .run_limit
                .map(|limit| limit.declared(Some(recording_run))),
            trace: self.trace.0.map(Into::into),
            sent_at: self.sent_at,
        }
    }
}

context_record! {
    /// A recorded start of a workflow run (`start`): [`WorkflowStartItem`].
    pub struct StartCall {
        workflow_run_id: Option<Uuid>,
        workflow_name: NameText => Workflow,
        version: Option<Small>,
        priority_override: Option<StepPriority> => Priority,
        retention: Option<RetentionWire> => Retention,
        plain_input: UserJson => Input,
        due: DueWire => Delay,
        deadline: StartDeadlineWire => Deadline,
        once: Option<OnceWire> => Key,
        /// The run limit that the definition of the target declares, in the
        /// form of a send: the core makes its key, with the recording run as
        /// the creating run.
        run_limit: Option<RunLimitWire>,
        trace: CallerTrace,
        started_at: Option<DateTime<Utc>>,
    }
}

impl StartCall {
    /// Converts this call into a [`WorkflowStartItem`] with its resolved
    /// retention class id, recorded by the durable run `recording_run` (the
    /// creating run of the started run).
    pub fn into_item(self, retention_class_id: i16, recording_run: Uuid) -> WorkflowStartItem {
        WorkflowStartItem {
            workflow_run_id: self.workflow_run_id,
            workflow_name: self.workflow_name.0,
            version: self.version.map(|version| version.0),
            priority_override: self.priority_override.map(|priority| priority.0),
            retention_class_id,
            retention_source: OptionSource::of(self.retention.is_some()),
            plain_input: self.plain_input.into_bytes(),
            due: self.due.into(),
            deadline: self.deadline.into(),
            once: self.once.map(Into::into),
            declared_run_limit: self
                .run_limit
                .map(|limit| limit.declared(Some(recording_run))),
            trace: self.trace.0.map(Into::into),
            started_at: self.started_at,
        }
    }
}

context_record! {
    /// A recorded signal to another run (`signal`): [`SignalSendRequest`].
    pub struct SignalCall {
        target: RunLocationWire => Run,
        expected_workflow_name: Option<NameText> => Workflow,
        signal_name: SignalNameText => Name,
        payload: UserJson => Payload,
        match_key: MatchKeyWire => MatchKey,
        dedup: DedupWire => DedupKey,
        request_id: Uuid,
    }
}

impl SignalCall {
    /// Converts this call into a [`SignalTargetRequest`] with its resolved
    /// target location (which may be `NotKnown`).
    pub fn into_target_request(
        self,
        target: crate::workflow_engine::durable::recorded_calls::WorkflowRunTarget,
    ) -> crate::workflow_engine::durable::recorded_calls::SignalTargetRequest {
        crate::workflow_engine::durable::recorded_calls::SignalTargetRequest {
            target,
            expected_workflow_name: self.expected_workflow_name.map(|name| name.0),
            signal_name: self.signal_name.0,
            payload: self.payload.into_bytes(),
            match_key: self.match_key.into(),
            dedup: self.dedup.into(),
            request_id: self.request_id,
        }
    }

    /// Converts this call into a [`SignalSendRequest`] with its resolved
    /// target location.
    pub fn into_request(self, target: WorkflowRunLocation) -> SignalSendRequest {
        SignalSendRequest {
            target,
            expected_workflow_name: self.expected_workflow_name.map(|name| name.0),
            signal_name: self.signal_name.0,
            payload: self.payload.into_bytes(),
            match_key: self.match_key.into(),
            dedup: self.dedup.into(),
            request_id: self.request_id,
        }
    }
}

context_record! {
    /// A recorded signal to the run of a key, or its start
    /// (`signal_or_start`): [`DurableSignalOrStartRequest`].
    pub struct SignalOrStartCall {
        start: StartCall => nested,
        signal_name: SignalNameText => Name,
        payload: UserJson => Payload,
        match_key: MatchKeyWire => MatchKey,
        dedup: DedupWire => DedupKey,
    }
}

impl SignalOrStartCall {
    /// Converts this call into a [`DurableSignalOrStartRequest`] with the
    /// resolved retention class id for its start, recorded by the durable run
    /// `recording_run`.
    pub fn into_request(
        self,
        start_retention_class_id: i16,
        recording_run: Uuid,
    ) -> DurableSignalOrStartRequest {
        DurableSignalOrStartRequest {
            start: self
                .start
                .into_item(start_retention_class_id, recording_run),
            signal_name: self.signal_name.0,
            payload: self.payload.into_bytes(),
            match_key: self.match_key.into(),
            dedup: self.dedup.into(),
        }
    }
}

context_record! {
    /// The reply to a received signal (`reply`).
    pub struct ReplyCall {
        received: ReceivedSignalWire => Received,
        plain_value: UserJson => Value,
    }
}

context_record! {
    /// The end request of another workflow run (`request_end`).
    pub struct RequestEndCall {
        target: RunLocationWire => Run,
        expected: ExpectedWorkflowWire => Run,
        window: DurationMicros => Window,
        reason: OperatorReason => Reason,
    }
}

context_record! {
    /// A recorded command on another workflow run (`command_workflow_run`).
    pub struct CommandCall {
        target: RunLocationWire => Run,
        expected: ExpectedWorkflowWire => Run,
        action: CommandActionWire,
        reason: OperatorReason => Reason,
    }
}

context_record! {
    /// A recorded cancel of a task run (`cancel_task_run`).
    pub struct CancelTaskCall {
        target: TaskLocationWire => Run,
        expected: RefDefinitionWire => Run,
        scope: CancelScopeWire => Scope,
        reason: OperatorReason => Reason,
    }
}

context_record! {
    /// A recorded read of another run (`read_other_run`).
    pub struct ReadOtherRunCall {
        target: ReadTargetWire => Run,
        what: ReadWhatWire,
    }
}

/// The members of a wait: the engine checks their count.
pub type WaitMembers = EngineList<WaitMemberWire, WAIT_MEMBER_MAXIMUM>;

context_record! {
    /// A wait for the first of its members (`wait_first`).
    pub struct WaitFirstCall {
        members: WaitMembers => Members,
        until: WaitUntilWire => Until,
        others: OtherMembersWire,
    }
}

context_record! {
    /// A wait for all of its members, with early signal members (`wait_all`).
    pub struct WaitAllCall {
        members: WaitMembers => Members,
        early: EngineList<SignalArrivalWire, WAIT_MEMBER_MAXIMUM> => OnSignal,
        until: WaitUntilWire => Until,
    }
}
