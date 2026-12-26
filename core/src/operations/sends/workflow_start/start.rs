//! The operations `StartWorkflow` and `StartWorkflowBatch` on the client's
//! own pool.
//!
//! A value holds the prepared start (validated, value-codec encoded, with its
//! pre-assigned run id) and the record that repairs a lost reply. Neither
//! operation checks the guards of the client or the `SendsAndStarts` rule: the
//! client does, before dispatch.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::registries::WorkflowForm;
use crate::broker::repeat::{
    repeat_workflow_start_batch_with_lineage, repeat_workflow_start_with_lineage,
};
use crate::client::Connected;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::made_ids::MadeIds;
use crate::operations::sends::workflow_start::answered::Answered;
use crate::operations::sends::workflow_start::lost::{batch_record, repeat_answer, start_record};
use crate::operations::{
    sealed, CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostCallRecord,
    LostReplyRepair, NoWaitOperation, OperationFuture, StatementAccess,
};
use crate::refusal::{
    Failure, Refusal, RefusalCode, RefusalOf, RunId, SubjectTarget, WorkflowRunId,
};
use crate::refusal_set;
use crate::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{
    start_in_one_statement, start_workflow_batch_with_lineage, start_workflow_with_lineage,
    OneStatementStart, StartLineage, StartMode, StartWorkflowAnswer, StartWorkflowBatchAnswer,
    StartWorkflowError,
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

    /// The start of a prepared start of a workflow of the form `form`: the
    /// repeat of a lost call decodes its text into one.
    ///
    /// Errors: the invalid-call refusal for a start whose repair text is over
    /// its size bound.
    pub(crate) fn of_prepared(
        prepared: PreparedWorkflowStart,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        let target = run_target(&prepared);
        let record = start_record(&prepared, form).map_err(|failure| {
            refusal_at_prepare(CallName::Start, target, failure, Self::REFUSALS)
        })?;
        Ok(Self {
            prepared,
            record,
            ids: MadeIds::now(),
        })
    }

    /// The start of a call that has retried for `age`.
    #[cfg(test)]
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

impl sealed::Sealed for StartWorkflow {}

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

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
        Box::pin(async move {
            match mode.copy {
                CallCopy::First => self.apply_first(on, mode.origin).await,
                CallCopy::Repeat => self.apply_repeat(on, mode.origin).await,
            }
        })
    }
}

impl StartWorkflow {
    fn site(&self) -> CallSite {
        CallSite {
            call: Self::CALL,
            access: StatementAccess::Writes,
            lost_reply: LostReplyRepair::Repeat(self.record.clone()),
        }
    }

    /// Starts the run: in one statement when the statement serves this start
    /// ([`start_in_one_statement`]), else with the transaction, which also
    /// answers a start that the statement did not write. A start whose run id
    /// is only old, because the call retried for long, goes on with no test of
    /// the clock; the statement writes no such start.
    async fn apply_first(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Answered<StartWorkflowAnswer>, Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let in_one_statement = start_in_one_statement(
            pools.main(),
            on.statement_log(),
            NoticeDrain::Pump(&pools),
            &self.prepared,
            start_lineage_of(origin),
        )
        .await
        .map_err(|error| error.failure(&site))?;
        match in_one_statement {
            OneStatementStart::Started(answer) => return Ok(Answered::first_copy(answer)),
            OneStatementStart::NotWritten(why) => tracing::debug!(
                ?why,
                "a start takes the transaction: the one statement wrote nothing"
            ),
        }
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

    /// Finds the first copy by the pre-assigned run id, or starts the run now.
    async fn apply_repeat(
        &self,
        on: &Connected,
        origin: CallOrigin,
    ) -> Result<Answered<StartWorkflowAnswer>, Failure> {
        let site = self.site();
        let pools = on.open_pools().map_err(|error| error.failure(&site))?;
        let outcome = repeat_workflow_start_with_lineage(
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
    #[cfg(test)]
    pub(crate) fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The prepared batch.
    pub(crate) fn prepared(&self) -> &PreparedWorkflowStartBatch {
        &self.prepared
    }
}

impl sealed::Sealed for StartWorkflowBatch {}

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

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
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
