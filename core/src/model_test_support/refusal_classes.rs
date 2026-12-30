//! One value of each refusal class.

use crate::catalog::{DeployCode, InvalidCallCode, RunEndKind, TaskRunStateCode, TransientCode};
use crate::core::call_name::CallName;
use crate::core::call_site::{LostCallRecord, LostCallText};
use crate::core::id_texts::FeedPositionText;
use crate::refusal::call_field::CallField;
use crate::refusal::ids::{
    BatchIndex, BoundedRunIds, NonEmptyRunIds, RunId, RunsToReconcile, TaskRunId, WorkflowRunId,
};
use crate::refusal::kind::{
    ApplyRefusedCause, BatchItemCause, CallerStatementCause, CurrentQuarantine, RefusalKind,
    RunStateCode, WhyUnknown,
};
use crate::refusal::subject::{NameKind, NamedTarget, RegisteredName};
use chrono::{DateTime, Utc};
use uuid::Uuid;

pub(crate) fn task_run() -> RunId {
    RunId::Task(TaskRunId::new(Uuid::nil()))
}

pub(crate) fn workflow_run() -> WorkflowRunId {
    WorkflowRunId::new(Uuid::nil())
}

pub(crate) fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a short name is a registered name")
}

pub(crate) fn named_target() -> NamedTarget {
    NamedTarget {
        kind: NameKind::Task,
        name: name("billing.send"),
    }
}

pub(crate) fn at() -> DateTime<Utc> {
    DateTime::<Utc>::UNIX_EPOCH
}

pub(crate) fn lost_record() -> LostCallRecord {
    LostCallRecord::new(
        CallName::Send,
        BoundedRunIds::new(vec![task_run()]).expect("one id"),
        LostCallText::new("text".to_owned()).expect("a short text"),
        crate::core::call_site::LostCallKeying::Unkeyed,
    )
}

pub(crate) type ClassSample = (&'static str, RefusalKind);

/// Domain and recovery classes 1 to 14 of v9, with their codes.
pub(crate) fn domain_classes_1() -> Vec<ClassSample> {
    vec![
        (
            "KEY_CONFLICT",
            RefusalKind::KeyConflict {
                existing: task_run(),
            },
        ),
        (
            "RUN_LIMIT_FULL",
            RefusalKind::RunLimitFull {
                limit: name("limit"),
                max_open: 3,
            },
        ),
        (
            "RUN_OF_ANOTHER_DEFINITION",
            RefusalKind::RunOfAnotherDefinition {
                found: named_target(),
            },
        ),
        (
            "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
            RefusalKind::TaskRunIsStepOfWorkflowRun {
                workflow_run: workflow_run(),
            },
        ),
        (
            "SIGNAL_DEDUP_KEY_CONFLICT",
            RefusalKind::SignalDedupKeyConflict {
                first_sent_at: at(),
            },
        ),
        ("SCHEDULE_NAME_TAKEN", RefusalKind::ScheduleNameTaken),
        ("RUN_NOT_FOUND", RefusalKind::RunNotFound),
        (
            "RUN_DROPPED_BY_RETENTION",
            RefusalKind::RunDroppedByRetention,
        ),
        (
            "RUN_DROPPED_OUTSIDE_RETENTION",
            RefusalKind::RunDroppedOutsideRetention,
        ),
        (
            "RUN_ALREADY_ENDED",
            RefusalKind::RunAlreadyEnded {
                end: RunEndKind::Failed,
                ended_at: at(),
            },
        ),
        (
            "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
            RefusalKind::SignalRefusedWorkflowRunEnding,
        ),
        ("ATTEMPT_LOST_CLAIM", RefusalKind::AttemptLostClaim),
        ("OUTPUT_AFTER_LIMIT", RefusalKind::OutputAfterLimit),
        (
            "INLINE_STEP_HAS_NO_OUTPUT",
            RefusalKind::InlineStepHasNoOutput,
        ),
    ]
}

/// Domain and recovery classes 15 to 28 of v9, with their codes.
pub(crate) fn domain_classes_2() -> Vec<ClassSample> {
    vec![
        (
            "SIGNAL_ALREADY_REPLIED",
            RefusalKind::SignalAlreadyReplied { replied_at: at() },
        ),
        ("SCHEDULE_WAS_REMOVED", RefusalKind::ScheduleWasRemoved),
        (
            "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
            RefusalKind::RepeatRefusedFirstCallNotCommitted,
        ),
        (
            "RUN_NOT_FOUND_MAY_STILL_COMMIT",
            RefusalKind::RunNotFoundMayStillCommit,
        ),
        (
            "COMMAND_NOT_ALLOWED_IN_STATE",
            RefusalKind::CommandNotAllowedInState {
                state: RunStateCode::Task(TaskRunStateCode::Running),
            },
        ),
        (
            "CANCEL_REFUSED_TASK_RUNNING",
            RefusalKind::CancelRefusedTaskRunning,
        ),
        (
            "SIGNAL_BUFFER_FULL",
            RefusalKind::SignalBufferFull { buffer_limit: 3 },
        ),
        (
            "APPLY_REFUSED",
            RefusalKind::ApplyRefused {
                cause: ApplyRefusedCause::Deploy(DeployCode::TaskNotRegistered),
            },
        ),
        (
            "ITEM_LIMIT_REACHED",
            RefusalKind::ItemLimitReached { items: 3 },
        ),
        (
            "RERUN_SOURCE_IS_CHILD",
            RefusalKind::RerunSourceIsChild {
                root: workflow_run(),
            },
        ),
        ("TOKEN_OF_ANOTHER_RUN", RefusalKind::TokenOfAnotherRun),
        (
            "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
            RefusalKind::WaitTargetRunsInsideWakeUp,
        ),
        ("COMMAND_ON_OWN_RUN", RefusalKind::CommandOnOwnRun),
        (
            "NEW_SEGMENT_WITH_OPEN_STEPS",
            RefusalKind::NewSegmentWithOpenSteps { open_steps: 3 },
        ),
    ]
}

/// Domain and recovery classes 29 to 42 of v9, with their codes.
pub(crate) fn domain_classes_3() -> Vec<ClassSample> {
    vec![
        (
            "VERSION_MOVE_CHANGES_RUN_LIMIT",
            RefusalKind::VersionMoveChangesRunLimit,
        ),
        (
            "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
            RefusalKind::VersionMoveDropsBufferedSignal {
                signal: name("signal"),
            },
        ),
        (
            "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
            RefusalKind::FireTimeTakenByAnotherRun { run: task_run() },
        ),
        (
            "FEED_POSITION_AHEAD_OF_READER",
            RefusalKind::FeedPositionAheadOfReader,
        ),
        ("SCHEDULE_OWNED_BY_CODE", RefusalKind::ScheduleOwnedByCode),
        (
            "BATCH_ITEM_REFUSED",
            RefusalKind::BatchItemRefused {
                item: BatchIndex::new(0).unwrap(),
                cause: BatchItemCause::InvalidCall {
                    code: InvalidCallCode::InputRefused,
                    field: CallField::Key,
                },
            },
        ),
        (
            "BATCH_ITEM_KEY_CONFLICT",
            RefusalKind::BatchItemKeyConflict {
                item: BatchIndex::new(0).unwrap(),
                existing: task_run(),
            },
        ),
        (
            "BATCH_ITEM_RUN_LIMIT_FULL",
            RefusalKind::BatchItemRunLimitFull {
                item: BatchIndex::new(1).unwrap(),
                limit: name("limit"),
            },
        ),
        ("NOT_QUARANTINED", RefusalKind::NotQuarantined),
        (
            "QUARANTINE_NOT_CURRENT",
            RefusalKind::QuarantineNotCurrent {
                current: CurrentQuarantine::NoQuarantine,
            },
        ),
        (
            "RERUN_REFUSED_SOURCE_COMPLETED",
            RefusalKind::RerunRefusedSourceCompleted,
        ),
        ("STEP_NOT_IN_GRAPH", RefusalKind::StepNotInGraph),
        (
            "FEED_GAP",
            RefusalKind::FeedGap {
                lowest_position: FeedPositionText::end_of_group(1),
            },
        ),
        ("ID_RANGE_CLOSED", RefusalKind::IdRangeClosed),
    ]
}

/// The classes of a worker, of a kept key, of a rerun source and of a run that is not
/// built or recorded yet, with their codes.
pub(crate) fn domain_classes_4() -> Vec<ClassSample> {
    vec![
        ("WORKER_NOT_FOUND", RefusalKind::WorkerNotFound),
        (
            "WORKER_ALREADY_DECLARED_DEAD",
            RefusalKind::WorkerAlreadyDeclaredDead { dead_at: at() },
        ),
        ("VALUE_ERASED", RefusalKind::ValueErased),
        (
            "RERUN_REFUSED_SOURCE_NOT_ENDED",
            RefusalKind::RerunRefusedSourceNotEnded,
        ),
        (
            "KEY_RUN_ENDING",
            RefusalKind::KeyRunEnding {
                run: workflow_run(),
            },
        ),
        (
            "KEY_RUN_ENDED_INSIDE_WINDOW",
            RefusalKind::KeyRunEndedInsideWindow {
                ended_run: workflow_run(),
                window_ends_at: at(),
            },
        ),
        (
            "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
            RefusalKind::KeyRunEndedKeyKeptForever {
                ended_run: workflow_run(),
            },
        ),
        ("STEP_NOT_RECORDED_YET", RefusalKind::StepNotRecordedYet),
        ("GRAPH_NOT_BUILT_YET", RefusalKind::GraphNotBuiltYet),
        (
            "FEED_READER_NOT_REGISTERED",
            RefusalKind::FeedReaderNotRegistered,
        ),
        (
            "CHILD_STEP_KEPT_RUNNING",
            RefusalKind::ChildStepKeptRunning {
                child: workflow_run(),
                parent_ended_at: at(),
            },
        ),
    ]
}

/// The classes of a lost reply, of the caller's transaction and of a reused
/// command id, with their codes.
pub(crate) fn domain_classes_5() -> Vec<ClassSample> {
    vec![
        (
            "OUTCOME_UNKNOWN",
            RefusalKind::OutcomeUnknown {
                why: WhyUnknown::ReplyLost,
                lost_call: lost_record(),
            },
        ),
        (
            "OUTCOME_UNKNOWN_CALL_AGAIN",
            RefusalKind::OutcomeUnknownCallAgain,
        ),
        (
            "OUTCOME_UNKNOWN_READS_THE_STATE",
            RefusalKind::OutcomeUnknownReadsTheState,
        ),
        (
            "OUTCOME_UNKNOWABLE",
            RefusalKind::OutcomeUnknowable {
                run_ids: RunsToReconcile::Runs(NonEmptyRunIds::new(vec![task_run()]).unwrap()),
            },
        ),
        (
            "CALLER_TRANSACTION_FAILED",
            RefusalKind::CallerTransactionFailed {
                cause: CallerStatementCause::Transient(TransientCode::DatabaseTransactionConflict),
            },
        ),
        ("COMMAND_ID_REUSED", RefusalKind::CommandIdReused),
    ]
}

/// One value of each of the domain and recovery classes, with its v9 code.
pub(crate) fn one_of_each_domain_class() -> Vec<ClassSample> {
    [
        domain_classes_1(),
        domain_classes_2(),
        domain_classes_3(),
        domain_classes_4(),
        domain_classes_5(),
    ]
    .concat()
}
