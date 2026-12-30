//! Tests of the retry and the repair inside one call of the app: the judgement
//! of one try, each path of the loop on scripted operations (a transient
//! fault, a lost reply, a database that refuses the next try, a first call
//! that did not commit, the bound passed for a call with a repeat, a call with
//! the same call again and a read, and a call that names a lost call), and the
//! three write paths on a real send.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use uuid::Uuid;

use perennial_core_model::catalog::RetryCondition;
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::crash_points::CrashPoint;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::fault_seam::{
    CrashOr, LostReplyArm, RecoveryFuture, TestFaultHooks,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{BoundedRunIds, RunId, SubjectTarget, TaskRunId};
use perennial_core_model::refusal::{Failure, Refusal, RefusalCode, RefusalKind};
use perennial_core_operations::client_calls::give_up::RepairCountsSnapshot;
use perennial_core_operations::client_calls::give_up::{GiveUpAfter, RepairCounts, RepairEvent};
use perennial_core_operations::operations::call_in_place::OnFailure;
use perennial_core_operations::operations::call_in_place::{AppCall, CallOf, TryOf};
use perennial_core_operations::operations::dispatch::{AllowedRefusals, Applied, TryEnd};
use perennial_core_operations::operations::operation::Tried;
use perennial_core_operations::operations::operation::{
    CoreOperation, EarlierCall, OutsideWait, WaitTry,
};
use perennial_core_operations::operations::repair::{
    dispatch_within_bound, given_up, judge, new_build_after, Again, CallBound, Judged, WriteReach,
};
use perennial_core_operations::operations::sends::task_send::SendTask;
use perennial_core_operations::operations::{CallCopy, CallMode};
use perennial_core_operations::operations::{
    CallName, LostCallRecord, LostCallText, LostReplyRepair, OperationFuture,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{SendItemOutcome, SendLimitDisposition};
use perennial_core_store::broker::pools::open_pools_for_test_url;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use tokio::time::{sleep, Instant};

/// A URL that no server answers: the scripted operations never check out a
/// connection.
const UNUSED_URL: &str = "postgresql://postgres@127.0.0.1:1/perennial_v10r_unused";

/// The record of a call is gone for a repeat only: the caller of a repeat gets
/// that answer, also from a call that does not list it; a first copy keeps its
/// own list.
#[test]
fn only_a_repeat_adds_the_answer_that_its_record_is_gone() {
    let listed: &'static [RefusalCode] = &[RefusalCode::OutcomeUnknown];

    let first = AllowedRefusals::of_copy(CallCopy::First, listed);
    assert!(first.contains(RefusalCode::OutcomeUnknown));
    assert!(!first.contains(RefusalCode::OutcomeUnknowable));

    let repeat = AllowedRefusals::of_copy(CallCopy::Repeat, listed);
    assert!(repeat.contains(RefusalCode::OutcomeUnknown));
    assert!(repeat.contains(RefusalCode::OutcomeUnknowable));
}

fn scripted_connection() -> Connected {
    Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(UNUSED_URL),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    )
}

fn run_id() -> RunId {
    RunId::Task(TaskRunId::new(Uuid::nil()))
}

pub(crate) fn record() -> LostCallRecord {
    LostCallRecord::new(
        CallName::Send,
        BoundedRunIds::new(vec![run_id()]).expect("one id"),
        LostCallText::new("lost-call-text".to_owned()).expect("a short text"),
        perennial_core_operations::operations::LostCallKeying::Unkeyed,
    )
}

fn transient() -> Failure {
    Failure::refused(
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
        "scripted transient fault",
    )
}

fn lost_reply() -> Failure {
    Failure::refused(
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record(),
        },
        "scripted lost reply",
    )
}

/// The refusal of a database that takes no write now.
fn read_only() -> Failure {
    Failure::refused(
        RefusalKind::Deploy(DeployCode::DatabaseReadOnly),
        "scripted read-only database",
    )
}

/// The answer of a call that may have written.
fn outcome_unknown() -> RefusalKind {
    RefusalKind::OutcomeUnknown {
        why: WhyUnknown::ReplyLost,
        lost_call: record(),
    }
}

/// A bound of `bound` and the counts that its call writes.
struct Bounded {
    bound: GiveUpAfter,
    counts: RepairCounts,
}

impl Bounded {
    fn call(&self) -> CallBound<'_> {
        CallBound {
            bound: self.bound,
            started: Instant::now(),
            counts: &self.counts,
        }
    }
}

fn bound(milliseconds: u32) -> Bounded {
    Bounded {
        bound: GiveUpAfter::from_micros(u64::from(milliseconds) * 1_000),
        counts: RepairCounts::default(),
    }
}

// ---- The judgement of one try ----

fn judged(failure: Failure, ran: CallCopy, reach: WriteReach) -> Judged<u32> {
    judge(Applied::Failed(failure), ran, reach, CallCopy::First)
}

fn again_of(judged: Judged<u32>) -> Again {
    match judged {
        Judged::Again(again) => again,
        Judged::Finished(applied) => panic!("the call should run again, got {applied:?}"),
    }
}

#[test]
fn an_answer_and_a_crash_finish_the_call() {
    for applied in [
        Applied::Answered(1_u32),
        Applied::Crashed(CrashPoint::AfterSendCommit),
    ] {
        let judged = judge(
            applied,
            CallCopy::First,
            WriteReach::NothingWritten,
            CallCopy::First,
        );
        assert!(matches!(judged, Judged::Finished(_)), "{judged:?}");
    }
}

#[test]
fn a_transient_fault_runs_the_same_copy_again_and_keeps_the_reach() {
    for (ran, reach) in [
        (CallCopy::First, WriteReach::NothingWritten),
        (CallCopy::Repeat, WriteReach::MayHaveWritten),
    ] {
        let again = again_of(judged(transient(), ran, reach));
        assert_eq!(
            (again.copy, again.reach, again.event),
            (ran, reach, RepairEvent::TransientRetried)
        );
    }
}

#[test]
fn a_database_that_refuses_a_try_ends_the_call_only_when_no_earlier_try_may_have_written() {
    let again = again_of(judged(
        read_only(),
        CallCopy::Repeat,
        WriteReach::MayHaveWritten,
    ));
    assert_eq!(
        (again.copy, again.reach, again.event),
        (
            CallCopy::Repeat,
            WriteReach::MayHaveWritten,
            RepairEvent::TransientRetried
        )
    );
    let first = judged(read_only(), CallCopy::First, WriteReach::NothingWritten);
    assert!(matches!(first, Judged::Finished(_)), "{first:?}");
}

#[test]
fn a_lost_reply_runs_the_repeat_and_a_write_may_have_committed() {
    let again = again_of(judged(
        lost_reply(),
        CallCopy::First,
        WriteReach::NothingWritten,
    ));
    assert_eq!(
        (again.copy, again.reach, again.event),
        (
            CallCopy::Repeat,
            WriteReach::MayHaveWritten,
            RepairEvent::LostReplyRepeated
        )
    );
}

#[test]
fn a_lost_reply_of_a_call_with_the_same_call_again_runs_the_first_copy() {
    let failure = Failure::refused(RefusalKind::OutcomeUnknownCallAgain, "lost");
    let again = again_of(judged(failure, CallCopy::First, WriteReach::NothingWritten));
    assert_eq!(
        (again.copy, again.reach, again.event),
        (
            CallCopy::First,
            WriteReach::MayHaveWritten,
            RepairEvent::LostReplyCalledAgain
        )
    );
}

#[test]
fn a_lost_reply_of_a_keyed_call_whose_key_can_name_another_run_runs_the_repeat_copy() {
    let failure = Failure::refused(RefusalKind::OutcomeUnknownCallAgain, "lost");
    let again = again_of(judge(
        Applied::Failed(failure),
        CallCopy::First,
        WriteReach::NothingWritten,
        CallCopy::Repeat,
    ));
    assert_eq!(
        (again.copy, again.reach, again.event),
        (
            CallCopy::Repeat,
            WriteReach::MayHaveWritten,
            RepairEvent::LostReplyCalledAgain
        )
    );
}

#[test]
fn a_repeat_that_proves_the_first_call_did_not_commit_runs_the_first_copy_again() {
    let failure = Failure::refused(RefusalKind::RepeatRefusedFirstCallNotCommitted, "closed");
    let again = again_of(judged(
        failure,
        CallCopy::Repeat,
        WriteReach::MayHaveWritten,
    ));
    assert_eq!(
        (again.copy, again.reach, again.event),
        (
            CallCopy::First,
            WriteReach::NothingWritten,
            RepairEvent::FirstCallNotCommittedCalledAgain
        )
    );
}

#[test]
fn a_refusal_that_is_not_a_fault_finishes_the_call() {
    let key_conflict = Failure::refused(RefusalKind::KeyConflict { existing: run_id() }, "key");
    let unknowable = Failure::refused(
        RefusalKind::OutcomeUnknowable {
            run_ids: perennial_core_model::refusal::RunsToReconcile::NoRunExists,
        },
        "gone",
    );
    let refused_first = Failure::refused(RefusalKind::RepeatRefusedFirstCallNotCommitted, "x");
    for (failure, ran) in [
        (key_conflict, CallCopy::First),
        (unknowable, CallCopy::Repeat),
        (refused_first, CallCopy::First),
    ] {
        let judged = judged(failure, ran, WriteReach::MayHaveWritten);
        assert!(matches!(judged, Judged::Finished(_)), "{judged:?}");
    }
}

#[test]
fn nothing_written_at_the_bound_answers_the_held_fault_and_a_repeat_that_found_no_first_call_answers_a_transient_one(
) {
    let held = again_of(judged(
        transient(),
        CallCopy::First,
        WriteReach::NothingWritten,
    ));
    let (failure, event) = given_up(held, None);
    assert_eq!(event, RepairEvent::GaveUpNothingWritten);
    assert_eq!(failure, transient());
    let closed = again_of(judged(
        Failure::refused(RefusalKind::RepeatRefusedFirstCallNotCommitted, "closed"),
        CallCopy::Repeat,
        WriteReach::MayHaveWritten,
    ));
    let (failure, _) = given_up(closed, None);
    assert!(matches!(
        failure,
        Failure::Refused {
            kind: RefusalKind::Transient(TransientCode::IdRangeNotOpen),
            ..
        }
    ));
}

// ---- Scripted operations ----

/// What one try of a [`Sequence`] does.
#[derive(Clone)]
enum Reply {
    Answer(u32),
    Fail(Failure),
}

/// An operation that does what its replies say, one for each try; the last
/// reply repeats. It records the copy of each try.
#[derive(Clone)]
struct Sequence {
    replies: Arc<Mutex<VecDeque<Reply>>>,
    copies: Arc<Mutex<Vec<CallCopy>>>,
    repair: LostReplyRepair,
    earlier: EarlierCall,
}

impl Sequence {
    fn new(repair: LostReplyRepair, replies: Vec<Reply>) -> Self {
        Self {
            replies: Arc::new(Mutex::new(replies.into())),
            copies: Arc::new(Mutex::new(Vec::new())),
            repair,
            earlier: EarlierCall::NoneNamed,
        }
    }

    fn copies(&self) -> Vec<CallCopy> {
        self.copies
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn next_reply(&self) -> Reply {
        let mut replies = self.replies.lock().unwrap_or_else(PoisonError::into_inner);
        match replies.len() {
            0 | 1 => replies.front().cloned().expect("a script has a reply"),
            _ => replies.pop_front().expect("a script has a reply"),
        }
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for Sequence {}

impl CoreOperation for Sequence {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = &[
        RefusalCode::DatabaseConnectionLost,
        RefusalCode::DatabaseReadOnly,
        RefusalCode::OutcomeUnknown,
        RefusalCode::OutcomeUnknownCallAgain,
        RefusalCode::KeyConflict,
        RefusalCode::RepeatRefusedFirstCallNotCommitted,
    ];
    type Answer = u32;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(run_id())
    }

    fn lost_reply(&self) -> LostReplyRepair {
        self.repair.clone()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.earlier.clone()
    }

    fn apply<'a>(self, _on: &'a Connected, mode: CallMode) -> OperationFuture<'a, u32> {
        Box::pin(async move {
            self.copies
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(mode.copy);
            match self.next_reply() {
                Reply::Answer(answer) => Ok(answer),
                Reply::Fail(failure) => Err(failure),
            }
        })
    }
}

async fn run(op: Sequence, within: &CallBound<'_>) -> Result<u32, Refusal> {
    dispatch_within_bound(
        &scripted_connection(),
        op,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
        within,
    )
    .await
}

fn creating(replies: Vec<Reply>) -> Sequence {
    Sequence::new(LostReplyRepair::Repeat(record()), replies)
}

/// A call that repeats the lost call of [`record`].
fn repeating(replies: Vec<Reply>) -> Sequence {
    Sequence {
        earlier: EarlierCall::LostItsReply(record()),
        ..creating(replies)
    }
}

#[tokio::test(start_paused = true)]
async fn a_transient_fault_before_the_write_is_retried_and_then_answered() {
    let op = creating(vec![
        Reply::Fail(transient()),
        Reply::Fail(transient()),
        Reply::Answer(5),
    ]);
    let within = bound(5_000);
    assert_eq!(run(op.clone(), &within.call()).await, Ok(5));
    assert_eq!(op.copies(), vec![CallCopy::First; 3]);
    assert_eq!(within.counts.snapshot().transient_retried, 2);
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_is_repeated_as_the_repeat_copy_and_answered() {
    let op = creating(vec![Reply::Fail(lost_reply()), Reply::Answer(8)]);
    let within = bound(5_000);
    assert_eq!(run(op.clone(), &within.call()).await, Ok(8));
    assert_eq!(op.copies(), vec![CallCopy::First, CallCopy::Repeat]);
    assert_eq!(within.counts.snapshot().lost_reply_repeated, 1);
}

#[tokio::test(start_paused = true)]
async fn a_repeat_that_proves_the_first_call_did_not_commit_makes_the_call_again() {
    let refused = Failure::refused(RefusalKind::RepeatRefusedFirstCallNotCommitted, "closed");
    let op = creating(vec![
        Reply::Fail(lost_reply()),
        Reply::Fail(refused),
        Reply::Answer(9),
    ]);
    let within = bound(5_000);
    assert_eq!(run(op.clone(), &within.call()).await, Ok(9));
    assert_eq!(
        op.copies(),
        vec![CallCopy::First, CallCopy::Repeat, CallCopy::First]
    );
    let counts = within.counts.snapshot();
    assert_eq!(counts.lost_reply_repeated, 1);
    assert_eq!(counts.first_call_not_committed_called_again, 1);
}

#[tokio::test(start_paused = true)]
async fn the_bound_passed_with_nothing_written_answers_the_transient_fault() {
    let op = creating(vec![Reply::Fail(transient())]);
    let within = bound(200);
    let refusal = run(op.clone(), &within.call())
        .await
        .expect_err("the bound passes");
    assert_eq!(
        refusal.kind,
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
    assert!(op.copies().len() > 1, "the bound allowed a retry");
    assert_eq!(within.counts.snapshot().gave_up_nothing_written, 1);
}

#[tokio::test(start_paused = true)]
async fn the_bound_passed_after_a_lost_reply_of_an_unkeyed_call_answers_its_text_for_a_repeat() {
    let op = creating(vec![Reply::Fail(lost_reply()), Reply::Fail(transient())]);
    let within = bound(200);
    let refusal = run(op, &within.call()).await.expect_err("the bound passes");
    assert_eq!(
        refusal.kind,
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record()
        }
    );
    assert_eq!(refusal.kind.retry(), RetryCondition::OnlyAsRepeat);
    assert_eq!(within.counts.snapshot().gave_up_outcome_unknown, 1);
}

#[tokio::test(start_paused = true)]
async fn a_read_only_database_after_a_lost_reply_answers_that_the_outcome_is_unknown_with_the_fault(
) {
    let op = creating(vec![Reply::Fail(lost_reply()), Reply::Fail(read_only())]);
    let within = bound(200);
    let refusal = run(op.clone(), &within.call())
        .await
        .expect_err("the bound passes");
    assert_eq!(refusal.kind, outcome_unknown());
    assert_eq!(
        refusal.detail.as_str(),
        "scripted lost reply; the last try met DATABASE_READ_ONLY: scripted read-only database"
    );
    assert!(op.copies().len() > 2, "the bound allowed another repeat");
    assert_eq!(within.counts.snapshot().gave_up_outcome_unknown, 1);
}

#[tokio::test(start_paused = true)]
async fn a_database_that_takes_writes_again_inside_the_bound_answers_the_repeat() {
    let op = creating(vec![
        Reply::Fail(lost_reply()),
        Reply::Fail(read_only()),
        Reply::Answer(8),
    ]);
    let within = bound(5_000);
    assert_eq!(run(op.clone(), &within.call()).await, Ok(8));
    assert_eq!(
        op.copies(),
        vec![CallCopy::First, CallCopy::Repeat, CallCopy::Repeat]
    );
}

#[tokio::test(start_paused = true)]
async fn a_read_only_database_at_the_first_try_is_answered_after_one_try() {
    let op = creating(vec![Reply::Fail(read_only())]);
    let within = bound(5_000);
    let refusal = run(op.clone(), &within.call()).await.expect_err("refused");
    assert_eq!(
        refusal.kind,
        RefusalKind::Deploy(DeployCode::DatabaseReadOnly)
    );
    assert_eq!(op.copies(), vec![CallCopy::First]);
}

#[tokio::test(start_paused = true)]
async fn a_repeat_that_meets_only_database_faults_answers_that_its_lost_call_is_unknown() {
    for fault in [transient(), read_only()] {
        let within = bound(200);
        let refusal = run(repeating(vec![Reply::Fail(fault)]), &within.call())
            .await
            .expect_err("the bound passes");
        assert_eq!(refusal.kind, outcome_unknown());
        let counts = within.counts.snapshot();
        assert_eq!(
            (
                counts.gave_up_outcome_unknown,
                counts.gave_up_nothing_written
            ),
            (1, 0)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_repeat_that_looked_for_its_lost_call_answers_what_it_found() {
    for found in [
        RefusalKind::KeyConflict { existing: run_id() },
        RefusalKind::RepeatRefusedFirstCallNotCommitted,
    ] {
        let op = repeating(vec![
            Reply::Fail(transient()),
            Reply::Fail(Failure::refused(found.clone(), "looked for the lost call")),
        ]);
        let within = bound(5_000);
        let refusal = run(op.clone(), &within.call()).await.expect_err("refused");
        assert_eq!(refusal.kind, found);
        assert_eq!(op.copies().len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn the_bound_passed_after_a_lost_reply_of_a_keyed_call_answers_the_same_call_again() {
    let lost = Failure::refused(RefusalKind::OutcomeUnknownCallAgain, "lost");
    let op = Sequence::new(
        LostReplyRepair::CallAgain,
        vec![Reply::Fail(lost), Reply::Fail(transient())],
    );
    let within = bound(200);
    let refusal = run(op.clone(), &within.call())
        .await
        .expect_err("the bound passes");
    assert_eq!(refusal.kind, RefusalKind::OutcomeUnknownCallAgain);
    assert_eq!(refusal.kind.retry(), RetryCondition::SameCallAgain);
    assert!(op.copies().iter().all(|copy| *copy == CallCopy::First));
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_of_a_call_with_the_same_call_again_runs_the_call_again() {
    let lost = Failure::refused(RefusalKind::OutcomeUnknownCallAgain, "lost");
    let op = Sequence::new(
        LostReplyRepair::CallAgain,
        vec![Reply::Fail(lost), Reply::Answer(3)],
    );
    let within = bound(5_000);
    assert_eq!(run(op.clone(), &within.call()).await, Ok(3));
    assert_eq!(op.copies(), vec![CallCopy::First; 2]);
    assert_eq!(within.counts.snapshot().lost_reply_called_again, 1);
}

#[tokio::test(start_paused = true)]
async fn a_read_retries_a_transient_fault_inside_the_bound_and_a_bound_of_zero_is_one_try() {
    let read = Sequence::new(
        LostReplyRepair::ReadOnly,
        vec![Reply::Fail(transient()), Reply::Answer(4)],
    );
    assert_eq!(run(read.clone(), &bound(5_000).call()).await, Ok(4));
    assert_eq!(read.copies(), vec![CallCopy::First; 2]);
    let once = Sequence::new(LostReplyRepair::ReadOnly, vec![Reply::Fail(transient())]);
    let refusal = run(once.clone(), &bound(0).call())
        .await
        .expect_err("one try");
    assert_eq!(
        refusal.kind,
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
    assert_eq!(once.copies().len(), 1);
}

// ---- An outside wait ----

/// What one try of a scripted wait does, one for each try.
#[derive(Debug, Clone, Copy)]
enum WaitStep {
    /// The wait reads well for this long, then a read meets a fault.
    FaultAfterGoodReadsFor(Duration),
    /// The first read meets a fault after this long.
    FaultAfter(Duration),
    /// The wait reads well up to its bound.
    TimesOut,
}

/// A wait of `max_wait` that does what its steps say. The answer is the length
/// that its last try waited, in milliseconds.
#[derive(Clone)]
struct ScriptedWait {
    max_wait: Duration,
    steps: Arc<Mutex<VecDeque<WaitStep>>>,
}

impl ScriptedWait {
    fn new(max_wait: Duration, steps: Vec<WaitStep>) -> Self {
        Self {
            max_wait,
            steps: Arc::new(Mutex::new(steps.into())),
        }
    }

    async fn run_try(self, wait_try: WaitTry) -> Result<u128, Failure> {
        let step = self
            .steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .expect("a script has a step for each try");
        match step {
            WaitStep::FaultAfterGoodReadsFor(length) => {
                sleep(length).await;
                wait_try.good_reads.note();
                Err(transient())
            }
            WaitStep::FaultAfter(length) => {
                sleep(length).await;
                Err(transient())
            }
            WaitStep::TimesOut => {
                wait_try.good_reads.note();
                sleep(wait_try.left).await;
                Ok(wait_try.left.as_millis())
            }
        }
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ScriptedWait {}

impl CoreOperation for ScriptedWait {
    const CALL: CallName = CallName::Wait;
    const REFUSALS: &'static [RefusalCode] = &[RefusalCode::DatabaseConnectionLost];
    type Answer = u128;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(run_id())
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn outside_wait(&self) -> OutsideWait {
        OutsideWait::AtMost(self.max_wait)
    }

    fn apply_try_of_wait<'a>(
        self,
        _on: &'a Connected,
        _mode: CallMode,
        wait_try: WaitTry,
    ) -> OperationFuture<'a, u128> {
        Box::pin(self.run_try(wait_try))
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, u128> {
        let wait_try = WaitTry::alone(self.max_wait);
        self.apply_try_of_wait(on, mode, wait_try)
    }
}

/// Asserts that a call took `length`: a timer of the runtime can end some
/// milliseconds late.
fn assert_ends_at(took: Duration, length: Duration) {
    assert!(
        took >= length && took < length + Duration::from_millis(20),
        "{took:?} is not {length:?}"
    );
}

/// The answer of the wait `op`, and how long its call took.
async fn waited(op: ScriptedWait, within: &Bounded) -> (Result<u128, Refusal>, Duration) {
    let started = Instant::now();
    let answer = dispatch_within_bound(
        &scripted_connection(),
        op,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
        &within.call(),
    )
    .await;
    (answer, started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn a_wait_that_met_a_fault_near_its_bound_still_ends_at_its_bound() {
    let max_wait = Duration::from_secs(5);
    let op = ScriptedWait::new(
        max_wait,
        vec![
            WaitStep::FaultAfterGoodReadsFor(Duration::from_millis(4_800)),
            WaitStep::TimesOut,
        ],
    );

    let (answer, took) = waited(op, &bound(5_000)).await;

    assert!(answer.is_ok_and(|left| left <= 200), "a rest of the bound");
    assert_ends_at(took, max_wait);
}

#[tokio::test(start_paused = true)]
async fn a_long_wait_tries_each_fault_after_a_good_read_again() {
    let minute = Duration::from_secs(60);
    let op = ScriptedWait::new(
        10 * minute,
        vec![
            WaitStep::FaultAfterGoodReadsFor(3 * minute),
            WaitStep::FaultAfter(Duration::from_secs(2)),
            WaitStep::FaultAfterGoodReadsFor(3 * minute),
            WaitStep::TimesOut,
        ],
    );

    let (answer, took) = waited(op, &bound(5_000)).await;

    assert!(answer.is_ok(), "{answer:?}");
    assert_ends_at(took, 10 * minute);
}

#[tokio::test(start_paused = true)]
async fn a_wait_gives_up_after_its_bound_from_the_first_fault_after_the_last_good_read() {
    let minute = Duration::from_secs(60);
    let mut steps = vec![WaitStep::FaultAfterGoodReadsFor(3 * minute)];
    steps.extend([WaitStep::FaultAfter(Duration::from_secs(2)); 4]);
    let op = ScriptedWait::new(10 * minute, steps);

    let (answer, took) = waited(op, &bound(5_000)).await;

    assert_eq!(
        answer.expect_err("the database stays away").kind,
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
    let after_the_last_good_read = took - 3 * minute;
    assert!(
        after_the_last_good_read >= Duration::from_secs(5)
            && after_the_last_good_read < Duration::from_secs(8),
        "{after_the_last_good_read:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_refusal_that_a_retry_cannot_change_is_answered_after_one_try() {
    let conflict = Failure::refused(RefusalKind::KeyConflict { existing: run_id() }, "key");
    let op = creating(vec![Reply::Fail(conflict)]);
    let within = bound(5_000);
    let refusal = run(op.clone(), &within.call()).await.expect_err("refused");
    assert_eq!(
        refusal.kind,
        RefusalKind::KeyConflict { existing: run_id() }
    );
    assert_eq!(op.copies().len(), 1);
    assert_eq!(within.counts.snapshot(), RepairCountsSnapshot::default());
}

// ---- Fault script for a real send ----

/// What one try does under a [`FaultScript`].
#[derive(Clone, Copy)]
pub(crate) enum Step {
    /// The try runs.
    Run,
    /// The try meets a transient fault before it writes.
    TransientBeforeWrite,
    /// The try runs and commits, and its reply is lost.
    CommitThenLoseReply,
    /// The try loses its reply before it writes anything.
    LoseReplyWithoutWriting,
}

/// A test runtime that plays one [`Step`] for each try, and runs every try
/// after the script.
pub(crate) struct FaultScript {
    steps: Mutex<VecDeque<Step>>,
    lost_call: LostCallRecord,
    tries: AtomicUsize,
}

impl FaultScript {
    pub(crate) fn new(steps: Vec<Step>, lost_call: LostCallRecord) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            lost_call,
            tries: AtomicUsize::new(0),
        })
    }

    pub(crate) fn tries(&self) -> usize {
        self.tries.load(Ordering::SeqCst)
    }

    fn next_step(&self) -> Step {
        let _previous = self.tries.fetch_add(1, Ordering::SeqCst);
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Step::Run)
    }

    fn lost(&self) -> Failure {
        Failure::refused(
            RefusalKind::OutcomeUnknown {
                why: WhyUnknown::ReplyLost,
                lost_call: self.lost_call.clone(),
            },
            "scripted lost reply",
        )
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for FaultScript {}

impl TestFaultHooks for FaultScript {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move {
            match self.next_step() {
                Step::Run => apply.await.map(CrashOr::Completed),
                Step::TransientBeforeWrite => Err(transient()),
                Step::CommitThenLoseReply => {
                    apply.await?;
                    Err(self.lost())
                }
                Step::LoseReplyWithoutWriting => Err(self.lost()),
            }
        })
    }

    fn take_lost_reply(&self, _call: CallName) -> LostReplyArm {
        LostReplyArm::NotArmed
    }

    fn recover_after_crash(&self, _point: CrashPoint) -> RecoveryFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

async fn sent_under(steps: Vec<Step>) -> (TaskSendFixture, Uuid, Arc<FaultScript>, RepairCounts) {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let mut item = TaskSendItem::new(
        "plain_task",
        fixture.period_14d_class,
        b"{\"a\":1}".to_vec(),
    );
    item.max_attempts = 2;
    let op = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("a send prepares");
    let id = op.task_run_id().uuid();
    let LostReplyRepair::Repeat(lost) = op.lost_reply() else {
        panic!("a send is repaired by a repeat");
    };
    let script = FaultScript::new(steps, lost);
    let counts = RepairCounts::default();
    let within = CallBound {
        bound: GiveUpAfter::from_micros(10_000_000),
        started: Instant::now(),
        counts: &counts,
    };
    let faults = FaultSeam::TestRuntime(Arc::clone(&script) as Arc<dyn TestFaultHooks>);
    let answer = dispatch_within_bound(&on, op, CallMode::FIRST_FROM_APP, &faults, &within)
        .await
        .expect("the send answers inside the bound");
    assert!(
        matches!(
            answer.item,
            SendItemOutcome::Sent { task_run_id, .. } | SendItemOutcome::Replayed { task_run_id, .. }
                if task_run_id == id
        ),
        "the answer names the first run id: {:?}",
        answer.item
    );
    (fixture, id, script, counts)
}

async fn count_runs(fixture: &TaskSendFixture, id: Uuid) -> i64 {
    sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await
        .expect("count the task runs of an id")
}

#[tokio::test]
async fn a_send_that_meets_a_transient_fault_before_the_write_is_retried_and_writes_one_run() {
    let (fixture, id, script, counts) =
        sent_under(vec![Step::TransientBeforeWrite, Step::TransientBeforeWrite]).await;
    assert_eq!(script.tries(), 3);
    assert_eq!(counts.snapshot().transient_retried, 2);
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_send_whose_reply_is_lost_after_the_commit_is_repaired_with_no_second_run() {
    let (fixture, id, script, counts) = sent_under(vec![Step::CommitThenLoseReply]).await;
    assert_eq!(script.tries(), 2);
    assert_eq!(counts.snapshot().lost_reply_repeated, 1);
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_send_whose_first_call_did_not_commit_is_made_by_its_repeat_with_one_run() {
    let (fixture, id, script, counts) = sent_under(vec![Step::LoseReplyWithoutWriting]).await;
    assert_eq!(script.tries(), 2);
    assert_eq!(counts.snapshot().lost_reply_repeated, 1);
    assert_eq!(count_runs(&fixture, id).await, 1);
}

/// Runs `op` under `steps` inside a bound of ten seconds, as the app calls it.
async fn repaired_under<O: CoreOperation>(
    on: &Connected,
    op: O,
    steps: Vec<Step>,
) -> (Result<O::Answer, Refusal>, Arc<FaultScript>, RepairCounts) {
    let LostReplyRepair::Repeat(lost) = op.lost_reply() else {
        panic!("a write is repaired by its record");
    };
    let script = FaultScript::new(steps, lost);
    let counts = RepairCounts::default();
    let within = CallBound {
        bound: GiveUpAfter::from_micros(10_000_000),
        started: Instant::now(),
        counts: &counts,
    };
    let faults = FaultSeam::TestRuntime(Arc::clone(&script) as Arc<dyn TestFaultHooks>);
    let answer = dispatch_within_bound(on, op, CallMode::FIRST_FROM_APP, &faults, &within).await;
    (answer, script, counts)
}

#[tokio::test]
async fn a_keyed_send_whose_reply_is_lost_after_the_commit_is_called_again_and_answers_its_own_run()
{
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let mut item = TaskSendItem::new(
        "plain_task",
        fixture.period_14d_class,
        b"{\"a\":1}".to_vec(),
    );
    item.max_attempts = 2;
    item.once = Some(perennial_core_model::core::SendOnce::new("repair-key", 3600).expect("a key"));
    let op = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("a send prepares");
    let id = op.task_run_id().uuid();
    let (answer, script, counts) = repaired_under(&on, op, vec![Step::CommitThenLoseReply]).await;
    let answer = answer.expect("the keyed send answers inside the bound");
    assert!(
        matches!(
            answer.item,
            SendItemOutcome::Sent { task_run_id, limit: SendLimitDisposition::Unlimited, .. } if task_run_id == id
        ),
        "the repaired call answers what its first call answered, a fresh Sent or Started of its own run: {:?}",
        answer.item
    );
    assert_eq!(script.tries(), 2);
    assert_eq!(counts.snapshot().lost_reply_called_again, 1);
    assert_eq!(counts.snapshot().lost_reply_repeated, 0);
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_keyed_start_whose_reply_is_lost_after_the_commit_is_called_again_and_answers_its_own_run(
) {
    use crate::durable::operation_tests::sends_workflow_start_fixture::{
        connected, harness, prepared_keyed_start,
    };
    use perennial_core_operations::operations::sends::workflow_start::StartWorkflow;
    use perennial_core_store::workflow_engine::start_statement::{
        StartLimitDisposition, StartWorkflowItemOutcome,
    };
    let h = harness().await;
    let on = connected(&h).await;
    let prepared = prepared_keyed_start(&h, "{}", "repair-start-key");
    let id = prepared.workflow_run_id;
    let op = StartWorkflow::of_prepared(prepared, WorkflowForm::Graph).expect("a start op");
    let (answer, script, counts) = repaired_under(&on, op, vec![Step::CommitThenLoseReply]).await;
    let answer = answer.expect("the keyed start answers inside the bound");
    assert!(
        matches!(
            answer.answer.item,
            StartWorkflowItemOutcome::Started { workflow_run_id, limit: StartLimitDisposition::Unlimited, .. } if workflow_run_id == id
        ),
        "the repaired call answers what its first call answered, a fresh Sent or Started of its own run: {:?}",
        answer.answer.item
    );
    assert_eq!(script.tries(), 2);
    assert_eq!(counts.snapshot().lost_reply_called_again, 1);
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_with_a_dedup_key_whose_reply_is_lost_after_the_commit_is_called_again_and_is_applied_once(
) {
    use crate::durable_test_support::graph_harness::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use perennial_core_model::core::declarations::WorkflowForm;
    use perennial_core_operations::operations::sends::signals::SignalWorkflow;
    use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
    use perennial_core_store::history::identity::uuid7::mint_workflow_id;
    use perennial_core_store::workflow_engine::signals::{
        SignalDedup, SignalMatchKey, SignalSendAnswer, SignalSendRequest,
    };
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.repair")
    }
    .with_signal("approval", 2);
    let h = GraphTestHarness::new(
        HarnessConfig::default()
            .with_workflow(durable)
            .observing_all_definitions(),
    )
    .await;
    let on = Connected::for_test_url(h.db.url()).await;
    let run = h.start_graph("dur.repair", 1, b"{}").await;
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.repair".to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"\"yes\"".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByKey("approval-1".to_owned()),
        request_id: mint_workflow_id().expect("a request id"),
    };
    let op = SignalWorkflow::prepare(request).expect("a valid signal");
    let (answer, script, counts) = repaired_under(&on, op, vec![Step::CommitThenLoseReply]).await;
    let answer = answer.expect("the keyed signal answers inside the bound");
    assert!(
        matches!(answer, SignalSendAnswer::AlreadyApplied { .. }),
        "the dedup key holds the call's own first copy: {answer:?}"
    );
    assert_eq!(script.tries(), 2);
    assert_eq!(counts.snapshot().lost_reply_called_again, 1);
    h.teardown().await;
}

/// A [`FaultScript`] that ends a workflow run after a try that failed, before
/// the next try: the run of a lost call can end while the call waits.
struct EndsARunAfterTheLostTry {
    script: Arc<FaultScript>,
    url: String,
    run: Uuid,
    retention_class_id: i16,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for EndsARunAfterTheLostTry {}

impl TestFaultHooks for EndsARunAfterTheLostTry {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move {
            let tried = self.script.guard_crash(apply).await;
            if tried.is_err() {
                let client = perennial_core_store::test_support::connect(&self.url).await;
                let _ended = client
                    .query_one(
                        "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                        &[&self.run, &self.retention_class_id],
                    )
                    .await
                    .expect("end the run");
            }
            tried
        })
    }

    fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        self.script.take_lost_reply(call)
    }

    fn recover_after_crash(&self, point: CrashPoint) -> RecoveryFuture<'_> {
        self.script.recover_after_crash(point)
    }
}

/// A signal-or-start of `dur.repair` with one key for every call, whose window
/// ends with the run, and with the dedup key `dedup_key`.
fn keyed_signal_or_start(
    retention_class_id: i16,
    dedup_key: &str,
) -> perennial_core_operations::operations::sends::signals::SignalOrStartWorkflow {
    use perennial_core_operations::operations::sends::signals::SignalOrStartWorkflow;
    use perennial_core_store::workflow_engine::signals::{
        SignalDedup, SignalMatchKey, SignalOrStartRequest,
    };
    use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
    let mut item =
        WorkflowStartItem::new("dur.repair", Some(1), retention_class_id, b"{}".to_vec());
    item.once = Some(perennial_core_model::core::SendOnce::new("repair-sos", 0).expect("a key"));
    let request = SignalOrStartRequest {
        start: prepare_workflow_start(&item, &Default::default()).expect("a start"),
        signal_name: "approval".to_owned(),
        payload: b"\"yes\"".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByKey(dedup_key.to_owned()),
    };
    SignalOrStartWorkflow::prepare(request, WorkflowForm::DurableFunction).expect("a valid call")
}

/// The signal of the lost call is in the run that the key named then. The run
/// ends before the next try, so the key lets a call start a new run.
#[tokio::test]
async fn a_signal_or_start_with_a_dedup_key_whose_run_ends_before_it_is_called_again_is_applied_once(
) {
    use crate::durable_test_support::graph_harness::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use perennial_core_store::workflow_engine::signals::{
        signal_or_start, SignalOrStartAnswer, SignalSendAnswer,
    };
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.repair")
    }
    .with_signal("approval", 2);
    let cfg = HarnessConfig::default()
        .with_workflow(durable)
        .observing_all_definitions();
    let h = GraphTestHarness::new(cfg).await;
    let on = Connected::for_test_url(h.db.url()).await;
    let first = keyed_signal_or_start(h.workflow_class_id, "approval-1");
    let run = first.new_run_id();
    let started = signal_or_start(&h.pool, StatementLog::Off, None, None, first.prepared())
        .await
        .expect("the key is free");
    assert!(
        matches!(started, SignalOrStartAnswer::StartedWithSignal { workflow_run_id, .. } if workflow_run_id == run),
        "got {started:?}"
    );
    let op = keyed_signal_or_start(h.workflow_class_id, "approval-2");
    let LostReplyRepair::Repeat(lost) = op.lost_reply() else {
        panic!("a signal-or-start is repaired by its record");
    };
    let faults = FaultSeam::TestRuntime(Arc::new(EndsARunAfterTheLostTry {
        script: FaultScript::new(vec![Step::CommitThenLoseReply], lost),
        url: h.db.url().to_owned(),
        run,
        retention_class_id: h.workflow_class_id,
    }));
    let within = bound(10_000);
    let answer =
        dispatch_within_bound(&on, op, CallMode::FIRST_FROM_APP, &faults, &within.call()).await;
    assert!(
        matches!(
            answer,
            Ok(SignalOrStartAnswer::SignaledOpenRun {
                workflow_run_id,
                signal: SignalSendAnswer::AlreadyApplied { .. },
                ..
            }) if workflow_run_id == run
        ),
        "the lost call signaled {run}, and the call again answered {answer:?}"
    );
    assert_eq!(within.counts.snapshot().lost_reply_called_again, 1);
    h.teardown().await;
}

/// A fault that ends the run of the lost call, and then starts a later run with
/// its key by the call `later`, before the next try.
struct MovesTheKeyAfterTheLostTry {
    ends: EndsARunAfterTheLostTry,
    pool: Arc<perennial_core_db::db::CorePool>,
    later: perennial_core_operations::operations::sends::signals::SignalOrStartWorkflow,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for MovesTheKeyAfterTheLostTry {}

impl TestFaultHooks for MovesTheKeyAfterTheLostTry {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move {
            let tried = self.ends.guard_crash(apply).await;
            if tried.is_err() {
                let call = self.later.prepared();
                let later = perennial_core_store::workflow_engine::signals::signal_or_start(
                    &self.pool,
                    StatementLog::Off,
                    None,
                    None,
                    call,
                )
                .await
                .expect("the key is free again");
                assert!(
                    matches!(
                        later,
                        perennial_core_store::workflow_engine::signals::SignalOrStartAnswer::StartedWithSignal { workflow_run_id, .. }
                            if workflow_run_id == call.new_run_id()
                    ),
                    "got {later:?}"
                );
            }
            tried
        })
    }

    fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        self.ends.take_lost_reply(call)
    }

    fn recover_after_crash(&self, point: CrashPoint) -> RecoveryFuture<'_> {
        self.ends.recover_after_crash(point)
    }
}

/// The signal of the lost call is in the run that the key named then. The run
/// ends, and the key names the run of another call before the next try.
#[tokio::test]
async fn a_signal_or_start_whose_key_names_a_later_run_when_it_is_called_again_is_applied_once() {
    use crate::durable_test_support::graph_harness::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use perennial_core_store::workflow_engine::signals::{
        signal_or_start, SignalOrStartAnswer, SignalSendAnswer,
    };
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.repair")
    }
    .with_signal("approval", 2);
    let cfg = HarnessConfig::default()
        .with_workflow(durable)
        .observing_all_definitions();
    let h = GraphTestHarness::new(cfg).await;
    let on = Connected::for_test_url(h.db.url()).await;
    let first = keyed_signal_or_start(h.workflow_class_id, "approval-1");
    let run = first.new_run_id();
    let started = signal_or_start(&h.pool, StatementLog::Off, None, None, first.prepared())
        .await
        .expect("the key is free");
    assert!(
        matches!(started, SignalOrStartAnswer::StartedWithSignal { workflow_run_id, .. } if workflow_run_id == run),
        "got {started:?}"
    );
    let op = keyed_signal_or_start(h.workflow_class_id, "approval-2");
    let LostReplyRepair::Repeat(lost) = op.lost_reply() else {
        panic!("a signal-or-start is repaired by its record");
    };
    let faults = FaultSeam::TestRuntime(Arc::new(MovesTheKeyAfterTheLostTry {
        ends: EndsARunAfterTheLostTry {
            script: FaultScript::new(vec![Step::CommitThenLoseReply], lost),
            url: h.db.url().to_owned(),
            run,
            retention_class_id: h.workflow_class_id,
        },
        pool: Arc::clone(&h.pool),
        later: keyed_signal_or_start(h.workflow_class_id, "approval-3"),
    }));
    let within = bound(10_000);
    let answer =
        dispatch_within_bound(&on, op, CallMode::FIRST_FROM_APP, &faults, &within.call()).await;
    assert!(
        matches!(
            answer,
            Ok(SignalOrStartAnswer::SignaledOpenRun {
                workflow_run_id,
                signal: SignalSendAnswer::AlreadyApplied { .. },
                ..
            }) if workflow_run_id == run
        ),
        "the lost call signaled {run}, and the call again answered {answer:?}"
    );
    assert_eq!(within.counts.snapshot().lost_reply_called_again, 1);
    h.teardown().await;
}

/// The key of the lost start is kept until its run ends. The run ends before
/// the next try: the key row still names the run, and its window passed.
#[tokio::test]
async fn a_keyed_start_whose_run_ends_before_it_is_called_again_answers_its_own_run() {
    use crate::durable_test_support::graph_harness::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use perennial_core_operations::operations::sends::workflow_start::StartWorkflow;
    use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
    use perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome;
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.repair")
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(durable)).await;
    let on = Connected::for_test_url(h.db.url()).await;
    let mut item =
        WorkflowStartItem::new("dur.repair", Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(perennial_core_model::core::SendOnce::new("repair-start", 0).expect("a key"));
    let prepared = prepare_workflow_start(&item, &Default::default()).expect("a start");
    let run = prepared.workflow_run_id;
    let op =
        StartWorkflow::of_prepared(prepared, WorkflowForm::DurableFunction).expect("a start op");
    let LostReplyRepair::Repeat(lost) = op.lost_reply() else {
        panic!("a start is repaired by its record");
    };
    let faults = FaultSeam::TestRuntime(Arc::new(EndsARunAfterTheLostTry {
        script: FaultScript::new(vec![Step::CommitThenLoseReply], lost),
        url: h.db.url().to_owned(),
        run,
        retention_class_id: h.workflow_class_id,
    }));
    let within = bound(10_000);
    let bounds = within.call();
    let called = dispatch_within_bound(&on, op, CallMode::FIRST_FROM_APP, &faults, &bounds);
    let answer = perennial_core_model::caught_future::caught(called).await;
    let own_run = match &answer {
        Ok(Ok(answered)) => match answered.answer.item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => Some(workflow_run_id),
            StartWorkflowItemOutcome::Replayed { .. } => None,
        },
        Ok(Err(_)) | Err(_) => None,
    };
    assert_eq!(
        own_run,
        Some(run),
        "the lost start made {run}, and the call again gave {answer:?}"
    );
    h.teardown().await;
}

// ---- A new build of the operation of a call ----

/// A first copy asks for a new build after tries that wrote nothing, and a repeat asks
/// after it settled the tries before it: the tries of the value end, and the call builds
/// its operation again.
#[test]
fn a_new_build_ends_the_tries_of_a_value_that_no_copy_of_it_wrote() {
    for (copy, reach) in [
        (CallCopy::First, WriteReach::NothingWritten),
        (CallCopy::Repeat, WriteReach::NothingWritten),
        (CallCopy::Repeat, WriteReach::MayHaveWritten),
    ] {
        let end = new_build_after::<()>(copy, reach);
        assert!(
            matches!(end, TryEnd::BuildAgain),
            "{copy:?} {reach:?}: {end:?}"
        );
    }
}

/// A first copy asks for a new build after a try that may have written. The new value
/// would not find that copy, so the ask is a defect.
#[test]
fn a_new_build_of_a_first_copy_after_a_try_that_may_have_written_is_a_defect() {
    let raised = std::panic::catch_unwind(|| {
        let _end = new_build_after::<()>(CallCopy::First, WriteReach::MayHaveWritten);
    });
    let payload = raised.expect_err("the ask is a defect");
    let defect = payload
        .downcast::<perennial_core_model::refusal::PerennialDefect>()
        .expect("a Perennial defect");
    assert_eq!(
        defect.cause,
        perennial_core_model::refusal::DefectCause::ContractBroken {
            what: perennial_core_model::refusal::ContractDefect::NewBuildAskedWhereNoneFollows,
        }
    );
}

struct CountingHappyOp {
    target_calls: Arc<AtomicUsize>,
    lost_reply_calls: Arc<AtomicUsize>,
    clone_calls: Arc<AtomicUsize>,
}

impl Clone for CountingHappyOp {
    fn clone(&self) -> Self {
        self.clone_calls.fetch_add(1, Ordering::Relaxed);
        Self {
            target_calls: Arc::clone(&self.target_calls),
            lost_reply_calls: Arc::clone(&self.lost_reply_calls),
            clone_calls: Arc::clone(&self.clone_calls),
        }
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for CountingHappyOp {}

impl CoreOperation for CountingHappyOp {
    const CALL: CallName = CallName::SendBatch;
    const REFUSALS: &'static [RefusalCode] = &[RefusalCode::OutcomeUnknown];
    type Answer = u32;

    fn target(&self) -> SubjectTarget {
        self.target_calls.fetch_add(1, Ordering::Relaxed);
        SubjectTarget::Run(run_id())
    }

    fn lost_reply(&self) -> LostReplyRepair {
        self.lost_reply_calls.fetch_add(1, Ordering::Relaxed);
        LostReplyRepair::Repeat(record())
    }

    fn is_write(&self) -> bool {
        true
    }

    fn apply<'a>(self, _on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, u32> {
        Box::pin(async { Ok(42) })
    }

    fn apply_ref<'a>(&'a self, _on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, u32> {
        Box::pin(async { Ok(42) })
    }
}

/// A happy-path call through `dispatch_within_bound` never builds `target()`,
/// `lost_reply()`, or clones the operation when `apply_ref` is implemented,
/// for both first and repeat copies.
#[tokio::test]
async fn happy_path_dispatch_within_bound_skips_target_and_lost_reply() {
    let on = scripted_connection();
    for mode in [
        CallMode::FIRST_FROM_APP,
        CallMode {
            copy: CallCopy::Repeat,
            ..CallMode::FIRST_FROM_APP
        },
    ] {
        let target_calls = Arc::new(AtomicUsize::new(0));
        let lost_reply_calls = Arc::new(AtomicUsize::new(0));
        let clone_calls = Arc::new(AtomicUsize::new(0));
        let op = CountingHappyOp {
            target_calls: Arc::clone(&target_calls),
            lost_reply_calls: Arc::clone(&lost_reply_calls),
            clone_calls: Arc::clone(&clone_calls),
        };
        let within = bound(5_000);
        let bounds = within.call();
        let answer = dispatch_within_bound(&on, op, mode, &FaultSeam::Production, &bounds)
            .await
            .expect("happy op succeeds");
        assert_eq!(answer, 42);
        assert_eq!(target_calls.load(Ordering::Relaxed), 0);
        assert_eq!(lost_reply_calls.load(Ordering::Relaxed), 0);
        assert_eq!(clone_calls.load(Ordering::Relaxed), 0);
    }
}

/// How many heap blocks `work` takes on this thread, with what it gives.
async fn blocks_of<T>(work: impl std::future::Future<Output = T>) -> (T, usize) {
    let before = alloc_count_of_this_thread();
    let given = work.await;
    (given, alloc_count_of_this_thread() - before)
}

fn happy_op() -> CountingHappyOp {
    CountingHappyOp {
        target_calls: Arc::new(AtomicUsize::new(0)),
        lost_reply_calls: Arc::new(AtomicUsize::new(0)),
        clone_calls: Arc::new(AtomicUsize::new(0)),
    }
}

/// A try takes two boxes: the future of the operation, and the one around it that puts the
/// answer into the call. A second try takes the same two, and so does a try of a wait.
#[tokio::test]
async fn each_try_of_a_call_takes_two_boxes() {
    let on = scripted_connection();
    let mut call = CallOf::built(happy_op());
    for what in [
        TryOf::Work,
        TryOf::Work,
        TryOf::Wait(WaitTry::alone(Duration::ZERO)),
    ] {
        let one_try = async { call.run_try(&on, CallMode::FIRST_FROM_APP, what).await };
        let (tried, blocks) = blocks_of(one_try).await;
        assert!(matches!(tried, Ok(Tried::Answered(()))), "got {tried:?}");
        assert_eq!(blocks, 2);
    }
    assert_eq!(call.into_answer(), 42);
}

/// The shared steps add no box to the two of the try: they borrow the call.
#[tokio::test]
async fn a_call_with_one_try_takes_the_boxes_of_its_try_only() {
    let on = scripted_connection();
    let within = bound(5_000);
    let bounds = within.call();
    let call = dispatch_within_bound(
        &on,
        happy_op(),
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
        &bounds,
    );
    let (answer, blocks) = blocks_of(call).await;
    assert_eq!(answer.expect("the call answers"), 42);
    assert_eq!(blocks, 2);
}

/// A progress write: it answers 0 when it was not kept.
#[derive(Clone)]
struct ProgressOp;

impl perennial_core_model::core::operation_form::sealed::Sealed for ProgressOp {}

impl CoreOperation for ProgressOp {
    const CALL: CallName = CallName::SendBatch;
    const REFUSALS: &'static [RefusalCode] = &[];
    const PROGRESS_WRITE_ANSWER: Option<fn() -> u32> = Some(|| 0);
    type Answer = u32;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::CallAgain
    }

    fn apply<'a>(self, _on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, u32> {
        Box::pin(async { Ok(7) })
    }
}

#[tokio::test]
async fn a_progress_write_gives_its_answer_and_after_a_lost_reply_the_one_of_a_write_not_kept() {
    let on = scripted_connection();
    for (reply_is_lost, answer) in [(false, 7), (true, 0)] {
        let mut call = CallOf::built(ProgressOp);
        assert_eq!(call.facts().on_failure, OnFailure::IsNotKept);
        let tried = call
            .run_try(&on, CallMode::FIRST_FROM_APP, TryOf::Work)
            .await;
        assert!(matches!(tried, Ok(Tried::Answered(()))), "got {tried:?}");
        if reply_is_lost {
            call.drop_answer();
        }
        assert_eq!(call.into_answer(), answer);
    }
}

/// The one try of a call of an attempt gives the operation up, so it clones nothing, and the
/// shared steps add no box to the two of the try.
#[tokio::test]
async fn a_call_of_an_attempt_takes_the_boxes_of_its_try_only() {
    let on = scripted_connection();
    let call = perennial_core_operations::operations::dispatch(
        &on,
        ProgressOp,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    );
    let (answer, blocks) = blocks_of(call).await;
    assert_eq!(answer.expect("the call answers"), 7);
    assert_eq!(blocks, 2);
}
