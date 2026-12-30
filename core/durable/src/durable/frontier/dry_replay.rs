//! The dry replay of one live durable run: the code of this build runs over
//! the recorded journal of the run, and nothing is written.
//!
//! The replay never claims the run and never begins a wake-up. It reads the
//! run, its version and the steps and outcomes of its active segment, builds
//! the context of a wake-up over them, and runs the body once:
//! - every recorded call that the body makes again must match its recorded
//!   step (the replay cursor classifies a difference as a journal mismatch or
//!   a changed step input);
//! - the first call that starts work (a call beyond the recorded steps, or
//!   the next attempt of an open inline or database step) ends the replay with
//!   a suspend before it runs or writes anything ([`DurableContext`] in dry
//!   replay mode);
//! - the body that returns must have consumed every recorded step.
//!
//! The step calls of the body look for their step bodies in the registered
//! code of the build. No step body runs. A step that has to run and whose body
//! the build does not have is a difference, because the build would quarantine
//! the run at that call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Instant;

use super::segment_values::{load_segment_values_in, StepsToReadValuesOf};
use super::{
    durable_run_input, load_active_segment_steps_in, load_durable_run_row_in, DurableContext,
    DurableRunInput, LeafNames, VersionMeta, LOAD_VERSION_META,
};
use crate::durable::body_panic::{legacy_result, settle_ended_body, BodyFuture, CaughtBody};
use crate::durable::context_database::ContextDatabase;
use crate::durable::replay::ReplayCursor;
use crate::durable::{DurableBodyError, DurableBodyResult};
use crate::host::hosted_steps::CodeAccess;
use crate::host::running_body::wake_up_body_scope::{WakeUpBodyScope, WakeUpTime};
use crate::host::running_body::wake_up_host::{WakeUpPhaseTracker, WakeUpWorkBell};
use crate::host::{DurableBody, DurableContextHandle};
use perennial_core_db::db::{CorePool, IsolationLevel, WorkDeadline};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_store::broker::claims::{load_retention_classes_on, retention_leaf_name};
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, query_in, roll_back, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use perennial_core_store::workflow_engine::hooks::HookTargetCache;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::quarantine::{
    render_quarantine_detail, QuarantineDetail,
};
use perennial_core_store::workflow_engine::run_origin::load_root_origin_on;

/// The end of a dry replay whose run input did not read for `cause`. Pure.
fn input_not_read(cause: &dyn std::fmt::Display) -> NotReplayable {
    NotReplayable {
        kind: NotReplayableKind::RecordUnreadable,
        cause: format!("the run input does not read: {cause}"),
    }
}

/// The time that the replay of one run may run: the body runs no step.
const DRY_REPLAY_TIME_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

/// What the dry replay of one run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DryReplayEnd {
    /// Every recorded call matched, and the body ended or reached its first
    /// call beyond the journal. `steps_replayed` recorded steps were met.
    Matched { steps_replayed: i32 },
    /// The first difference: the new code would quarantine the run here.
    Differs {
        reason: QuarantineReason,
        /// The step of the difference, when the reason names one.
        step_seq: Option<i32>,
        text: String,
    },
    /// The body failed with an error that is no replay difference; `kind`
    /// says which and `cause` has its words. `steps_replayed` recorded steps
    /// were met before it.
    Failed {
        kind: DryReplayFailure,
        cause: String,
        steps_replayed: i32,
    },
    /// The run cannot be replayed at all; `kind` says why and `cause` has the
    /// words.
    NotReplayable {
        kind: NotReplayableKind,
        cause: String,
    },
}

/// Why the body of a dry replay failed with no replay difference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DryReplayFailure {
    /// The run, its version or its leaf is gone: the run ended or was dropped
    /// while the replay ran.
    RunGone,
    /// The body called `new_segment` and the call was refused (open steps
    /// remain, or the carried value is too large or does not encode).
    BodyNewSegmentRefused,
    /// The body returned a declared workflow failure.
    BodyWorkflowFailed,
    /// The body called a context method with an argument that the call
    /// refuses.
    BodyCallInvalid,
    /// The body made a recorded call that the next wake-up makes again.
    BodyCallDeferred,
    /// A read of the database failed.
    ReadFailed,
}

/// Why a run cannot be replayed at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotReplayableKind {
    /// The run, its version or its retention class has no record.
    RunGone,
    /// A stored value of the run (its input) does not read.
    RecordUnreadable,
}

/// What a dry replay reads.
pub struct DryReplayInputs<'a> {
    pub pool: &'a Arc<CorePool>,
    pub log: StatementLog,
    pub codec: Arc<dyn ValueCodec>,
    pub notice_pump: Arc<OpenPools>,
    pub max_steps_per_segment: i32,
    pub run: WorkflowRunLocation,
    /// The registered code of the build: the step calls of a hosted body find
    /// their step bodies there.
    pub code: CodeAccess,
}

/// The leaf names of the run's retention class.
fn leaves_of(
    run: WorkflowRunLocation,
    meta: perennial_core_db::db::retention_class_cache::RetentionClassMeta,
) -> Result<LeafNames, BrokerError> {
    let leaf =
        |table: &str| retention_leaf_name(table, run.workflow_run_id, run.retention_class_id, meta);
    Ok(LeafNames {
        task_ends_leaf: leaf("perennial_task_run_ends")?,
        run_leaf: leaf("perennial_workflow_runs")?,
        steps_leaf: leaf("perennial_workflow_run_steps")?,
        outcomes_leaf: leaf("perennial_workflow_run_step_outcomes")?,
        published_leaf: leaf("perennial_workflow_run_published_values")?,
        events_leaf: leaf("perennial_workflow_run_events")?,
        wake_ups_leaf: leaf("perennial_workflow_run_wake_ups")?,
        signals_leaf: leaf("perennial_workflow_run_signals")?,
        replies_leaf: leaf("perennial_workflow_run_signal_replies")?,
    })
}

/// A run that cannot be replayed, with the words of the cause.
pub struct NotReplayable {
    kind: NotReplayableKind,
    cause: String,
}

impl NotReplayable {
    fn gone(cause: &str) -> Self {
        Self {
            kind: NotReplayableKind::RunGone,
            cause: cause.to_owned(),
        }
    }

    fn end(self) -> DryReplayEnd {
        DryReplayEnd::NotReplayable {
            kind: self.kind,
            cause: self.cause,
        }
    }
}

/// Everything that the body of the replay runs over.
struct Loaded {
    context: DurableContext,
}

/// Reads the run and builds the dry context, or says why the run cannot be
/// replayed.
async fn load_context(
    inputs: &DryReplayInputs<'_>,
) -> Result<Result<Loaded, NotReplayable>, BrokerError> {
    let run = inputs.run;
    let log = inputs.log;
    let deadline = inputs.pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(inputs.pool, &LOAD_VERSION_META, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[run.retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&run.retention_class_id) else {
        return Ok(Err(NotReplayable::gone(
            "the retention class of the run is not registered",
        )));
    };
    let leaves = leaves_of(run, meta)?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let loaded = read_journal(&mut tx, inputs, &leaves).await?;
    // The transaction ends here and is not only dropped: a dropped one closes its
    // connection, and the origin of the root is read on the same one.
    roll_back(tx, deadline).await?;
    let Some((stored_run, version_meta, steps, outcomes, cancelled_causes, stored_value_limit)) =
        loaded
    else {
        return Ok(Err(NotReplayable::gone(
            "the run or its version has no record",
        )));
    };
    let super::DurableRunWithInput { run: row, input } = stored_run;
    let origin = row.run_origin()?;
    let root_origin = match row.root_workflow_run_id == row.id {
        true => origin.clone(),
        false => {
            let root = (row.root_workflow_run_id, run.retention_class_id);
            load_root_origin_on(&mut conn, log, &leaves.run_leaf, root, deadline).await?
        }
    };
    drop(conn);
    let decoded_input =
        match durable_run_input(inputs.pool, log, &row, input, inputs.codec.as_ref()).await? {
            DurableRunInput::Decoded(bytes) => bytes,
            DurableRunInput::CodecFailed(cause) => return Ok(Err(input_not_read(&cause))),
            DurableRunInput::Unreadable(cause) => return Ok(Err(input_not_read(&cause))),
        };
    let mut cursor = ReplayCursor::new(
        row.segment,
        row.segment_first_seq,
        Some(inputs.max_steps_per_segment),
        steps,
        outcomes,
    );
    if let Some(stored) = row.segment_step_limit {
        cursor.keep_stored_step_limit(i32::from(stored));
    }
    cursor.set_cancelled_step_causes(cancelled_causes);
    let parts = ContextParts {
        row,
        leaves,
        version_meta,
        stored_value_limit,
        decoded_input,
        cursor,
        origin,
        root_origin,
    };
    Ok(Ok(Loaded {
        context: new_context(inputs, parts),
    }))
}

/// What the dry context is built from.
struct ContextParts {
    row: super::DurableRunRow,
    leaves: LeafNames,
    version_meta: VersionMeta,
    stored_value_limit: usize,
    decoded_input: super::SharedBytes,
    cursor: ReplayCursor,
    origin: perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin,
    root_origin: perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin,
}

/// The context of the dry replay. Pure.
fn new_context(inputs: &DryReplayInputs<'_>, parts: ContextParts) -> DurableContext {
    let ContextParts {
        row,
        leaves,
        version_meta,
        stored_value_limit,
        decoded_input,
        cursor,
        origin,
        root_origin,
    } = parts;
    let cancel = tokio_util::sync::CancellationToken::new();
    // The body of a dry replay holds no seat: nothing waits for its work.
    let no_time = WakeUpTime {
        left: std::time::Duration::ZERO,
        cancel_grace: std::time::Duration::ZERO,
    };
    let work = WakeUpBodyScope::new(inputs.run.workflow_run_id, no_time, cancel.clone());
    DurableContext {
        database: ContextDatabase::new(Arc::clone(inputs.pool), None),
        step_pool: super::StepPool::SameAsWakeUp,
        log: inputs.log,
        // No worker rings it: a dry replay has no command.
        work_came: WakeUpWorkBell::default(),
        codec: Arc::clone(&inputs.codec),
        leaves,
        record_clock_and_look_text: std::sync::OnceLock::new(),
        wake_up: super::ContextWakeUp::DryReplay { run: inputs.run },
        version_meta,
        root_workflow_run_id: row.root_workflow_run_id,
        depth: row.depth,
        trace_id: row.trace_id,
        trace_carrier: row.trace_carrier.clone(),
        stored_value_limit,
        decoded_input,
        cursor,
        open_steps: row.open_steps,
        failed_steps: row.failed_steps,
        next_ended_rank: row.next_ended_rank,
        phase: WakeUpPhaseTracker::default(),
        wake_up_deadline: Instant::now() + DRY_REPLAY_TIME_LIMIT,
        cancel,
        work: Arc::new(work),
        notice_pump: Arc::clone(&inputs.notice_pump),
        hook_targets: Arc::new(HookTargetCache::new()),
        listed_tasks: std::collections::HashMap::new(),
        registry_cache: Arc::new(crate::durable::registry_cache::DurableRegistryCache::new()),
        version_move: super::MoveReplay::OwnVersion,
        pending_record: None,
        staged_segment_refusals: Vec::new(),
        segment_call: super::segment_input::SegmentCall::NotAccepted,
        origin,
        root_origin,
    }
}

type CancelledCauses = std::collections::HashMap<
    i32,
    (
        Option<perennial_core_model::catalog::CancelCause>,
        Option<perennial_core_model::catalog::DeadlineCause>,
    ),
>;

type Journal = (
    super::DurableRunWithInput,
    VersionMeta,
    Vec<super::RecordedStepRow>,
    Vec<super::RecordedStepValue>,
    CancelledCauses,
    usize,
);

async fn load_version_meta_in(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    deadline: WorkDeadline,
) -> Result<Option<VersionMeta>, BrokerError> {
    let version_rows = query_in(
        tx,
        log,
        &LOAD_VERSION_META
            .bind()
            .value(&workflow_version_id)
            .finish(),
        deadline,
    )
    .await?;
    let Some(version_row) = version_rows.first() else {
        return Ok(None);
    };
    Ok(Some(VersionMeta {
        workflow_id: column(version_row, &LOAD_VERSION_META, "workflow_id")?,
        workflow_version_id: column(version_row, &LOAD_VERSION_META, "workflow_version_id")?,
        workflow_name: column(version_row, &LOAD_VERSION_META, "workflow_name")?,
    }))
}

/// The run row, its version, and the steps and outcomes of its active
/// segment, in one read transaction; none when the run or its version has
/// no row, or when the leaf of the run row, of the steps, of the outcomes or of the
/// causes of the cancelled steps is gone. The caller rolls back in every case.
///
/// Errors: a statement failed, or a stored fact broke its contract.
async fn read_journal(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    inputs: &DryReplayInputs<'_>,
    leaves: &LeafNames,
) -> Result<Option<Journal>, BrokerError> {
    let (log, run) = (inputs.log, inputs.run);
    let deadline = inputs.pool.worker_parent_work_deadline();
    let load = load_durable_run_row_in(tx, log, &leaves.run_leaf, run, None, false, deadline);
    let mut loaded = match load.await? {
        LeafAnswer::Answered(Some(loaded)) => loaded,
        LeafAnswer::Answered(None) | LeafAnswer::LeafGone => return Ok(None),
    };
    let (_now, stored_value_limit) =
        read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let Some(version_meta) =
        load_version_meta_in(tx, log, loaded.run.workflow_version_id, deadline).await?
    else {
        return Ok(None);
    };
    let load = load_active_segment_steps_in(
        tx,
        log,
        &leaves.steps_leaf,
        run.workflow_run_id,
        run.retention_class_id,
        loaded.run.segment_first_seq,
        deadline,
    );
    let LeafAnswer::Answered(steps) = load.await? else {
        return Ok(None);
    };
    loaded.run = loaded.run.with_the_counters_of_now(&steps);
    let segment = StepsToReadValuesOf {
        run,
        after_seq: loaded.run.segment_first_seq,
        steps: &steps,
    };
    let load = load_segment_values_in(tx, log, leaves, &segment, deadline);
    let LeafAnswer::Answered(outcomes) = load.await? else {
        return Ok(None);
    };
    let read = super::cancel_causes::causes_of_cancelled_steps_in(tx, log, run, &steps, deadline);
    let LeafAnswer::Answered(cancelled_causes) = read.await? else {
        return Ok(None);
    };
    Ok(Some((
        loaded,
        version_meta,
        steps,
        outcomes,
        cancelled_causes,
        stored_value_limit,
    )))
}

/// Runs `body` over the recorded journal of `inputs.run` and reports the
/// first difference, if any.
///
/// Errors: [`BrokerError`] when a read failed; nothing was written either
/// way.
pub(crate) async fn dry_replay_run<F>(
    inputs: &DryReplayInputs<'_>,
    body: F,
) -> Result<DryReplayEnd, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let mut loaded = match load_context(inputs).await? {
        Ok(loaded) => loaded,
        Err(not_replayable) => return Ok(not_replayable.end()),
    };
    // The body starts in the first poll, so a panic of its start is caught as one of the body.
    let running: BodyFuture<'_> = Box::pin(async { body(&mut loaded.context).await });
    let result = legacy_result(CaughtBody::new(running).await);
    Ok(end_of(result, &loaded.context))
}

/// Runs the hosted `body` over the recorded journal of `inputs.run` and
/// reports the first difference, if any. The body gets the handle of the
/// dry context; its end is settled by the one rule of the engine
/// (`settle_body_end`), so a body of a host that unwinds or stays pending
/// at its first call beyond the journal is a match.
///
/// Errors: [`BrokerError`] when a read failed; nothing was written either
/// way.
pub async fn dry_replay_hosted(
    inputs: &DryReplayInputs<'_>,
    body: &dyn DurableBody,
) -> Result<DryReplayEnd, BrokerError> {
    let loaded = match load_context(inputs).await? {
        Ok(loaded) => loaded,
        Err(not_replayable) => return Ok(not_replayable.end()),
    };
    let handle = DurableContextHandle::with_code(loaded.context, inputs.code.clone());
    let ended = CaughtBody::watching(Box::new(|context| body.run(context)), handle.clone())
        .run_and_drop()
        .await;
    let result = settle_ended_body(&handle, ended).await;
    let context = handle.context().lock().await;
    Ok(end_of(result, &context))
}

/// The end of a dry replay for the result of its body. Pure.
fn end_of(
    result: Result<DurableBodyResult, DurableBodyError>,
    context: &DurableContext,
) -> DryReplayEnd {
    let steps_replayed = context.cursor.next_seq() - context.cursor.segment_first_seq() - 1;
    match result {
        Ok(_returned) => match context.cursor.verify_body_return_complete() {
            Ok(()) => DryReplayEnd::Matched { steps_replayed },
            Err(mismatch) => differs(&mismatch.detail),
        },
        Err(DurableBodyError::Suspend(_signal)) => DryReplayEnd::Matched { steps_replayed },
        Err(DurableBodyError::Quarantine(detail)) => differs(&detail),
        Err(other) => DryReplayEnd::Failed {
            kind: failure_kind_of(&other),
            cause: other.to_string(),
            steps_replayed,
        },
    }
}

/// The kind of a body error that is no suspension and no quarantine. Pure.
///
/// Panics for an error that a dry replay cannot raise: it runs no step, holds
/// no claim and moves no version, so a wake-up time limit, a lost claim and a
/// version move are defects of the replay, not states of a run.
fn failure_kind_of(error: &DurableBodyError) -> DryReplayFailure {
    match error {
        DurableBodyError::RunAbsent => DryReplayFailure::RunGone,
        DurableBodyError::NewSegment(_) => DryReplayFailure::BodyNewSegmentRefused,
        DurableBodyError::WorkflowFailed { .. } => DryReplayFailure::BodyWorkflowFailed,
        DurableBodyError::InvalidCall(_) => DryReplayFailure::BodyCallInvalid,
        DurableBodyError::CallDeferred { .. } => DryReplayFailure::BodyCallDeferred,
        DurableBodyError::Broker(_) | DurableBodyError::DatabaseFailureOfCall { .. } => {
            DryReplayFailure::ReadFailed
        }
        DurableBodyError::Suspend(_)
        | DurableBodyError::Quarantine(_)
        | DurableBodyError::WakeUpTimeLimit { .. }
        | DurableBodyError::LostClaim
        | DurableBodyError::RunNotActive { .. }
        | DurableBodyError::VersionMoveRefused(_)
        | DurableBodyError::VersionMoveSuperseded => {
            panic!("a dry replay cannot end with the body error: {error}")
        }
    }
}

fn differs(detail: &QuarantineDetail) -> DryReplayEnd {
    let step_seq = if let QuarantineDetail::JournalMismatch { step_seq, .. }
    | QuarantineDetail::StepInputChanged { step_seq, .. } = detail
    {
        Some(*step_seq)
    } else {
        None
    };
    DryReplayEnd::Differs {
        reason: detail.reason(),
        step_seq,
        text: render_quarantine_detail(detail),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durable::invalid_call::InvalidDurableCall;
    use crate::durable::segments::NewSegmentError;
    use crate::durable::DeferredCallCause;

    /// Each body error that a dry replay can meet has its own failure kind:
    /// a refused new segment, a returned workflow failure, an invalid call and
    /// a deferred call are four kinds, not one.
    #[test]
    fn each_cause_of_a_refused_body_call_is_its_own_failure_kind() {
        let cases = [
            (
                DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps {
                    open_steps: 1,
                }),
                DryReplayFailure::BodyNewSegmentRefused,
            ),
            (
                DurableBodyError::WorkflowFailed {
                    error_code: "DECLINED".to_owned(),
                    error_message: None,
                    error_data: None,
                },
                DryReplayFailure::BodyWorkflowFailed,
            ),
            (
                DurableBodyError::InvalidCall(InvalidDurableCall::SleepNotAboveZero),
                DryReplayFailure::BodyCallInvalid,
            ),
            (
                DurableBodyError::CallDeferred {
                    step_seq: 2,
                    cause: DeferredCallCause::KeyMovedDuringCall { tries: 3 },
                },
                DryReplayFailure::BodyCallDeferred,
            ),
            (DurableBodyError::RunAbsent, DryReplayFailure::RunGone),
        ];
        for (error, expected) in cases {
            assert_eq!(failure_kind_of(&error), expected, "{error}");
        }
    }

    /// A body error that a dry replay cannot raise (here a lost claim) is a
    /// defect: `failure_kind_of` panics with the error.
    #[test]
    #[should_panic(expected = "a dry replay cannot end with the body error")]
    fn a_body_error_that_a_dry_replay_cannot_raise_is_a_defect() {
        let _kind = failure_kind_of(&DurableBodyError::LostClaim);
    }
}
