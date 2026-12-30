//! The operations `StartWorkflow` and `StartWorkflowBatch` on the client's
//! own pool.
//!
//! A value holds the prepared start (validated, value-codec encoded, with its
//! pre-assigned run id) and the record that repairs a lost reply. Neither
//! operation checks the guards of the client or the `SendsAndStarts` rule: the
//! client does, before dispatch.
//!
//! One start is one call with one retention class: the first copy and every
//! repeat write this class, and the lost call record names it. When the
//! registry no longer gives a class that the process remembered, the start
//! writes nothing and asks its call for a new build ([`ClassOfStart`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::dispatch::new_build_asked_where_none_follows;
use crate::operations::operation::Tried;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::made_ids::MadeIds;
use crate::operations::sends::task_send::made_with::{
    tried_of_repeat_in_call, AfterFirstStatement,
};
use crate::operations::sends::workflow_start::answered::Answered;
use crate::operations::sends::workflow_start::class_of_version::{
    first_copy_statement, repeated, ClassOfStart,
};
use crate::operations::sends::workflow_start::lost::{batch_record, repeat_answer, start_record};
use crate::operations::{
    CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostCallRecord,
    LostReplyRepair, NoWaitOperation, OperationFuture, StatementAccess,
};
use crate::refusal_set;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    Failure, Refusal, RefusalCode, RunId, SubjectTarget, WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::repeat::{
    repeat_workflow_start_batch_with_lineage, LeftOutOptions, RepeatOutcome,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow_batch_with_lineage, start_workflow_with_lineage, StartLineage, StartMode,
    StartWorkflowAnswer, StartWorkflowBatchAnswer, StartWorkflowError,
};

/// The start lineage of `origin`: a caller starts with origin 1; a queued
/// attempt or an inline step starts with origin 7 and its task run id.
fn start_lineage_of(origin: CallOrigin) -> StartLineage {
    match origin {
        CallOrigin::App => StartLineage::Caller,
        CallOrigin::Attempt(attempt) => StartLineage::StartedByTaskRun {
            task_run_id: attempt.fence.task_run_id,
        },
        CallOrigin::InlineStep(fence) => StartLineage::StartedByTaskRun {
            task_run_id: fence.step_task_run.uuid(),
        },
    }
}

/// A start of one root workflow run (v9: Python `app.start`, TypeScript
/// `app.start`, Rust `Client::start` and `Client::start_keyed`).
#[derive(Debug, Clone)]
pub struct StartWorkflow {
    prepared: PreparedWorkflowStart,
    /// Where the retention class of `prepared` comes from. The lost call record
    /// says the same ([`ClassOfStart::in_the_record`]).
    class: ClassOfStart,
    record: LostCallRecord,
    ids: MadeIds,
}

impl StartWorkflow {
    /// The start of `item`: its input validated and encoded, its run id
    /// assigned.
    ///
    /// Errors: the refusal that the call answers for an item that fails its
    /// boundary check. Pure: it reads no database.
    pub(crate) fn prepare(
        item: &WorkflowStartItem,
        config: &PrepareWorkflowStartConfig<'_>,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        let prepared = prepare_workflow_start(item, config).map_err(|error| {
            let site = prepare_site();
            refusal_at_prepare(
                CallName::Start,
                SubjectTarget::NoTarget,
                error.failure(&site),
                Self::REFUSALS,
            )
        })?;
        Self::of_prepared(prepared, form)
    }

    /// The start of a prepared start of a workflow of the form `form`, whose
    /// retention class the caller gave or the call read from the registry.
    ///
    /// Errors: the invalid-call refusal for a start whose repair text is over
    /// its size bound.
    pub(crate) fn of_prepared(
        prepared: PreparedWorkflowStart,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        Self::with_class(prepared, form, ClassOfStart::GivenOrRead)
    }

    /// The start of [`StartWorkflow::of_prepared`] whose retention class the
    /// pool remembered for its version. The lost call record of the start says
    /// that no statement compared it.
    ///
    /// Errors: as [`StartWorkflow::of_prepared`].
    pub(crate) fn of_remembered(
        prepared: PreparedWorkflowStart,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        Self::with_class(prepared, form, ClassOfStart::Remembered)
    }

    /// The start that the text of a lost call holds: the call `repeat` decodes
    /// the text into one. `class` says whether the process that lost the call
    /// remembered the retention class.
    ///
    /// Errors: as [`StartWorkflow::of_prepared`].
    pub(crate) fn of_lost_call(
        prepared: PreparedWorkflowStart,
        form: WorkflowForm,
        class: LeftOutOptions,
    ) -> Result<Self, Refusal> {
        Self::with_class(prepared, form, ClassOfStart::of_lost_call(class))
    }

    /// The start of `prepared`, whose retention class comes from `class`, and its
    /// lost call record.
    ///
    /// Errors: as [`StartWorkflow::of_prepared`].
    fn with_class(
        prepared: PreparedWorkflowStart,
        form: WorkflowForm,
        class: ClassOfStart,
    ) -> Result<Self, Refusal> {
        let target = run_target(&prepared);
        let record = start_record(&prepared, form, class.in_the_record()).map_err(|failure| {
            refusal_at_prepare(CallName::Start, target, failure, Self::REFUSALS)
        })?;
        Ok(Self {
            prepared,
            class,
            record,
            ids: MadeIds::now(),
        })
    }

    /// The start of a call that has retried for `age`.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The prepared start.
    pub(crate) fn prepared(&self) -> &PreparedWorkflowStart {
        &self.prepared
    }

    /// The workflow name that the start targets.
    pub fn workflow_name(&self) -> &str {
        &self.prepared.workflow_name
    }

    /// The workflow version that the start targets, if pinned.
    pub fn workflow_version(&self) -> Option<i16> {
        self.prepared.version
    }
}

/// The site of a step that runs before any statement: nothing is written.
fn prepare_site() -> CallSite {
    CallSite {
        call: CallName::Start,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn run_target(prepared: &PreparedWorkflowStart) -> SubjectTarget {
    SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(
        prepared.workflow_run_id,
    )))
}

impl perennial_core_model::core::operation_form::sealed::Sealed for StartWorkflow {}

impl CoreOperation for StartWorkflow {
    const CALL: CallName = CallName::Start;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::KeyConflict,
            RefusalCode::RunLimitFull,
            RefusalCode::OutcomeUnknown,
            RefusalCode::AttemptLostClaim,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = Answered<StartWorkflowAnswer>;

    /// The key names no run, or a later one, when the run of the lost copy
    /// ended and its window passed.
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::Repeat;

    fn target(&self) -> SubjectTarget {
        run_target(&self.prepared)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.record.clone())
    }

    fn is_write(&self) -> bool {
        true
    }

    /// Starts the run as [`StartWorkflow::apply_once_into`] does, in a call
    /// that cannot build the start again: a value that was made with a remembered
    /// class and asks for a new build is a defect there.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
        Box::pin(async move {
            match self.try_once(on, mode).await? {
                Tried::Answered(answer) => Ok(answer),
                Tried::BuildAgain => new_build_asked_where_none_follows(),
            }
        })
    }

    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, Self::Answer> {
        Box::pin(async move {
            match self.try_once(on, mode).await? {
                Tried::Answered(answer) => Ok(answer),
                Tried::BuildAgain => new_build_asked_where_none_follows(),
            }
        })
    }

    /// Starts the run on the main pool, or, for a repeat, finds the first copy by
    /// the pre-assigned run id.
    fn apply_once_into<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<Self::Answer>,
    ) -> OperationFuture<'a, Tried<()>> {
        Box::pin(async move { Ok(self.try_once(on, mode).await?.keep_in(answer)) })
    }

    fn apply_into<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<Self::Answer>,
    ) -> OperationFuture<'a, Tried<()>> {
        Box::pin(async move { Ok(self.try_once(on, mode).await?.keep_in(answer)) })
    }
}

impl StartWorkflow {
    /// One try, as a copy of `mode`.
    async fn try_once(
        &self,
        on: &Connected,
        mode: CallMode,
    ) -> Result<Tried<Answered<StartWorkflowAnswer>>, Failure> {
        match mode.copy {
            CallCopy::First => self.apply_first(on, mode.origin).await,
            CallCopy::Repeat => {
                let outcome = self.repeat_outcome(on, mode.origin).await?;
                tried_of_repeat_in_call(outcome, |outcome| self.answer_of_repeat(outcome))
            }
        }
    }

    fn site(&self) -> CallSite {
        CallSite {
            call: Self::CALL,
            access: StatementAccess::Writes,
            lost_reply: LostReplyRepair::Repeat(self.record.clone()),
        }
    }

    /// Starts the run: in one statement when the statement serves this start,
    /// else with the transaction, which also answers a start that the statement
    /// did not write.
    ///
    /// A start with a remembered class writes it only after a compare with the
    /// registry: by the statement, or, when the statement writes nothing, by a
    /// read before the transaction. When the registry gives another class, the
    /// start writes nothing: the pool forgets the class of the version, and the
    /// answer is [`Tried::BuildAgain`] ([`first_copy_statement`]).
    async fn apply_first(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Tried<Answered<StartWorkflowAnswer>>, Failure> {
        let site = self.site();
        let lineage = start_lineage_of(origin);
        match first_copy_statement(on, &site, &self.prepared, self.class, lineage).await? {
            AfterFirstStatement::Written(answer) => {
                Ok(Tried::Answered(Answered::first_copy(answer)))
            }
            AfterFirstStatement::NewBuild => Ok(Tried::BuildAgain),
            AfterFirstStatement::Transaction => self
                .start_by_transaction(on, origin)
                .await
                .map(Tried::Answered),
        }
    }

    /// Starts the run in one transaction on the main pool. A start whose run id
    /// is only old, because the call retried for long, goes on with no test of
    /// the clock; the statement writes no such start.
    ///
    /// Errors: the failure of the start. After a lost reply the transaction may
    /// have committed.
    async fn start_by_transaction(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Answered<StartWorkflowAnswer>, Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let start = |mode: StartMode| {
            start_workflow_with_lineage(
                pools.main(),
                on.statement_log(),
                NoticeDrain::Pump(&pools),
                &self.prepared,
                start_lineage_of(origin),
                mode,
            )
        };
        let started = match start(StartMode::Fresh).await {
            Err(StartWorkflowError::ClientClockSkewTooLarge {
                id_time, db_now, ..
            }) if self.ids.are_only_old(id_time, db_now) => start(StartMode::Repeat).await,
            started => started,
        };
        started
            .map(Answered::first_copy)
            .map_err(|error| error.failure(&site))
    }

    /// Finds the first copy by the pre-assigned run id and the class of this
    /// value, or starts the run now as a call from `origin`: the call `repeat`
    /// takes this.
    ///
    /// The repeat never takes another class. It looks for the first copy first.
    /// Only when it finds none and its class was remembered, it reads the
    /// registry, and it writes only when the registry still gives the class
    /// ([`repeated`]).
    ///
    /// Errors: the failure of the repeat (`RepeatRefusedFirstCallNotCommitted`,
    /// `OutcomeUnknowable`, or the failure of the statements).
    pub(crate) async fn apply_repeat(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Answered<StartWorkflowAnswer>, Failure> {
        let outcome = self.repeat_outcome(on, origin).await?;
        self.answer_of_repeat(outcome)
    }

    /// The outcome of the repeat of this start as a call from `origin`.
    ///
    /// Errors: the failure of the look, of the compare or of the write of the
    /// repeat ([`repeated`]).
    async fn repeat_outcome(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<RepeatOutcome<StartWorkflowAnswer>, Failure> {
        let site = self.site();
        let lineage = start_lineage_of(origin);
        repeated(on, &site, &self.prepared, self.class, lineage).await
    }

    /// The answer of a repeat of this start that ended with `outcome`. Pure.
    ///
    /// Errors: as [`repeat_answer`].
    fn answer_of_repeat(
        &self,
        outcome: RepeatOutcome<StartWorkflowAnswer>,
    ) -> Result<Answered<StartWorkflowAnswer>, Failure> {
        let (answer, committed) = repeat_answer(outcome, &self.record)?;
        Ok(Answered::repeated(answer, committed))
    }
}

/// The start of a workflow run from an attempt or an inline step: it waits
/// for nothing.
impl NoWaitOperation for StartWorkflow {}

impl NoWaitOperation for StartWorkflowBatch {}

/// A start of 1 to 1,000 root workflow runs, all or none (v9: `app.start_batch`).
#[derive(Debug, Clone)]
pub struct StartWorkflowBatch {
    prepared: PreparedWorkflowStartBatch,
    record: LostCallRecord,
    ids: MadeIds,
}

impl StartWorkflowBatch {
    /// The start batch of `batch`.
    ///
    /// Errors: the refusal that the call answers for a batch that fails its
    /// boundary check. Pure: it reads no database.
    pub(crate) fn prepare(
        batch: &WorkflowStartBatch,
        config: &PrepareWorkflowStartConfig<'_>,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        let prepared = prepare_workflow_start_batch(batch, config).map_err(|error| {
            let site = CallSite {
                call: CallName::StartBatch,
                ..prepare_site()
            };
            refusal_at_prepare(
                CallName::StartBatch,
                SubjectTarget::NoTarget,
                error.failure(&site),
                Self::REFUSALS,
            )
        })?;
        Self::of_prepared(prepared, form)
    }

    /// The start batch of a prepared batch of a workflow of the form `form`.
    ///
    /// Errors: the invalid-call refusal for a batch whose repair text is over
    /// its size bound.
    pub(crate) fn of_prepared(
        prepared: PreparedWorkflowStartBatch,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        let record = batch_record(&prepared, form).map_err(|failure| {
            refusal_at_prepare(
                CallName::StartBatch,
                SubjectTarget::NoTarget,
                failure,
                Self::REFUSALS,
            )
        })?;
        Ok(Self {
            prepared,
            record,
            ids: MadeIds::now(),
        })
    }

    /// The start batch of a call that has retried for `age`.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The prepared batch.
    pub(crate) fn prepared(&self) -> &PreparedWorkflowStartBatch {
        &self.prepared
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for StartWorkflowBatch {}

impl CoreOperation for StartWorkflowBatch {
    const CALL: CallName = CallName::StartBatch;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::BatchItemRefused,
            RefusalCode::BatchItemKeyConflict,
            RefusalCode::BatchItemRunLimitFull,
            RefusalCode::OutcomeUnknown,
            RefusalCode::AttemptLostClaim,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = Answered<StartWorkflowBatchAnswer>;

    /// As for one start ([`StartWorkflow`]).
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::Repeat;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.record.clone())
    }

    fn is_write(&self) -> bool {
        true
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
        Box::pin(async move { self.apply_ref(on, mode).await })
    }

    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, Self::Answer> {
        Box::pin(async move {
            match mode.copy {
                CallCopy::First => self.apply_first(on, mode.origin).await,
                CallCopy::Repeat => self.apply_repeat(on, mode.origin).await,
            }
        })
    }
}

impl StartWorkflowBatch {
    fn site(&self) -> CallSite {
        CallSite {
            call: Self::CALL,
            access: StatementAccess::Writes,
            lost_reply: LostReplyRepair::Repeat(self.record.clone()),
        }
    }

    /// Starts the runs, as [`StartWorkflow`] starts one.
    async fn apply_first(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Answered<StartWorkflowBatchAnswer>, Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let start = |mode: StartMode| {
            start_workflow_batch_with_lineage(
                pools.main(),
                on.statement_log(),
                NoticeDrain::Pump(&pools),
                &self.prepared,
                start_lineage_of(origin),
                mode,
            )
        };
        let started = match start(StartMode::Fresh).await {
            Err(StartWorkflowError::ClientClockSkewTooLarge {
                id_time, db_now, ..
            }) if self.ids.are_only_old(id_time, db_now) => start(StartMode::Repeat).await,
            started => started,
        };
        started
            .map(Answered::first_copy)
            .map_err(|error| error.failure(&site))
    }

    /// Finds the first copy by the run ids, or starts the runs now.
    async fn apply_repeat(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Answered<StartWorkflowBatchAnswer>, Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let outcome = repeat_workflow_start_batch_with_lineage(
            pools.main(),
            on.statement_log(),
            NoticeDrain::Pump(&pools),
            &self.prepared,
            start_lineage_of(origin),
        )
        .await
        .map_err(|error| error.failure(&site))?;
        let (answer, committed) = repeat_answer(outcome, &self.record)?;
        Ok(Answered::repeated(answer, committed))
    }
}
