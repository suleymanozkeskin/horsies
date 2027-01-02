//! Tests of the second try of a creating call. What the call depends on
//! changes between its tries: its run ends, its key moves to another run, its
//! deadline passes, or the database clock moves on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;
use uuid::Uuid;

use crate::client::operation_tests::wire_sends_test_support::failed_task_run;
use perennial_core_durable::durable::operation_tests::repair::{FaultScript, Step};
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    connected, failed_run, harness, rerun_request, DURABLE, GRAPH,
};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::caught_future::{caught, Panicked};
use perennial_core_model::core::crash_points::CrashPoint;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::fault_seam::{
    CrashOr, FaultSeam, LostReplyArm, RecoveryFuture, TestFaultHooks,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::core::SendOnce;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{Refusal, RefusalKind};
use perennial_core_operations::client_calls::give_up::GiveUpAfter;
use perennial_core_operations::client_calls::give_up::RepairCounts;
use perennial_core_operations::operations::repair::{dispatch_within_bound, CallBound};
use perennial_core_operations::operations::repeat::Repeat;
use perennial_core_operations::operations::sends::task_send::{
    RerunTaskRun, SendTask, SendTaskBatch,
};
use perennial_core_operations::operations::sends::workflow_start::{
    RerunWorkflowRun, StartWorkflow, StartWorkflowBatch, StartWorkflowItemOutcome,
};
use perennial_core_operations::operations::{
    dispatch, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::outbox::WorkflowDefinition;
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, PreparedTaskSend, TaskSendBatch,
    TaskSendDeadline, TaskSendItem,
};
use perennial_core_store::history::rerun::{
    RerunKey, TaskRerunAnswer, TaskRerunRequest, WorkflowRerunAnswer,
};
use perennial_core_store::test_support::failed_run::failed_run_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    WorkflowStartBatch, WorkflowStartDeadline, WorkflowStartItem,
};

/// A time above the accepted clock skew of a client (300 seconds).
const LONG_RETRY: Duration = Duration::from_secs(360);

/// The bound of each call of a test, which is never reached.
const CALL_BOUND: GiveUpAfter = GiveUpAfter::from_micros(60_000_000);

/// The longest wait for a call and its pause: above [`CALL_BOUND`], so only a
/// call that hangs reaches it.
const HANG_LIMIT: Duration = Duration::from_secs(120);

/// The end of the first try of a call, and the go for its second one.
struct Pause {
    first_try_ended: oneshot::Sender<()>,
    go_on: oneshot::Receiver<()>,
}

/// A test runtime that plays `script`, and pauses the call once, after its
/// first try.
struct PauseAfterFirstTry {
    script: Arc<FaultScript>,
    pause: Mutex<Option<Pause>>,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for PauseAfterFirstTry {}

impl TestFaultHooks for PauseAfterFirstTry {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move {
            let tried = self.script.guard_crash(apply).await;
            let pause = self
                .pause
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(pause) = pause {
                pause.first_try_ended.send(()).expect("the test waits");
                pause.go_on.await.expect("the test lets the call go on");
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

/// Calls `op` as an app does. The first try ends as `first_try`; then `change`
/// runs, and the call tries again. A defect of the call is the outer `Err`.
async fn called<O: CoreOperation>(
    on: &Connected,
    op: O,
    first_try: Step,
    change: impl Future<Output = ()>,
) -> Result<Result<O::Answer, Refusal>, Panicked> {
    let LostReplyRepair::Repeat(lost) = op.lost_reply() else {
        panic!("a creating call is repaired by its record");
    };
    let (first_try_ended, ended) = oneshot::channel();
    let (go, go_on) = oneshot::channel();
    let faults = FaultSeam::TestRuntime(Arc::new(PauseAfterFirstTry {
        script: FaultScript::new(vec![first_try], lost),
        pause: Mutex::new(Some(Pause {
            first_try_ended,
            go_on,
        })),
    }));
    let counts = RepairCounts::default();
    let within = CallBound {
        bound: CALL_BOUND,
        started: Instant::now(),
        counts: &counts,
    };
    let mode = CallMode::FIRST_FROM_APP;
    let call = caught(dispatch_within_bound(on, op, mode, &faults, &within));
    let between_the_tries = async {
        ended.await.expect("the first try ends");
        change.await;
        go.send(()).expect("the call waits for its go");
    };
    let both = async { tokio::join!(call, between_the_tries) };
    let (answer, ()) = tokio::time::timeout(HANG_LIMIT, both)
        .await
        .expect("the call answers");
    answer
}

/// Calls `op` once.
async fn called_once<O: CoreOperation>(on: &Connected, op: O) -> Result<O::Answer, Refusal> {
    dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await
}

async fn tasks() -> (TaskSendFixture, Connected) {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    (fixture, on)
}

fn plain_item(fixture: &TaskSendFixture, input: &str) -> TaskSendItem {
    TaskSendItem::new(
        "plain_task",
        fixture.period_14d_class,
        input.as_bytes().to_vec(),
    )
}

fn keyed_item(fixture: &TaskSendFixture, key: &str, keep_seconds: u64) -> TaskSendItem {
    let mut item = plain_item(fixture, "{}");
    item.once = Some(SendOnce::new(key, keep_seconds).expect("a key"));
    item
}

fn send_of(item: &TaskSendItem) -> SendTask {
    SendTask::prepare(item, &PrepareSendConfig::default()).expect("a valid send")
}

fn batch_of(items: Vec<TaskSendItem>) -> SendTaskBatch {
    SendTaskBatch::prepare(&TaskSendBatch::new(items), &PrepareSendConfig::default())
        .expect("a valid batch")
}

fn sent(item: &SendItemOutcome, run: Uuid) -> bool {
    matches!(item, SendItemOutcome::Sent { task_run_id, .. } if *task_run_id == run)
}

/// The run `run` of `plain_task` completes.
async fn end_run(fixture: &TaskSendFixture, run: Uuid) {
    let class = fixture.period_14d_class;
    let _ended_at = fixture.end_task_run_completed(run, class).await;
}

/// The database clock moves on by `by`.
async fn clock_moves(fixture: &TaskSendFixture, by: Duration) {
    let _now = fixture.advance_clock(by).await;
}

/// The run `ended` completes, and another caller then sends `next`.
async fn end_run_then_send(fixture: &TaskSendFixture, ended: Uuid, next: &PreparedTaskSend) {
    end_run(fixture, ended).await;
    let _sent = send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        next,
        SendMode::Fresh,
    )
    .await
    .expect("the send of another caller");
}

#[tokio::test]
async fn a_keyed_send_and_a_keyed_batch_whose_run_ends_before_the_next_try_answer_their_own_run() {
    let (fixture, on) = tasks().await;
    let send = send_of(&keyed_item(&fixture, "one", 0));
    let run = send.task_run_id().uuid();
    let ends = end_run(&fixture, run);
    let answer = called(&on, send, Step::CommitThenLoseReply, ends).await;
    assert!(
        matches!(&answer, Ok(Ok(answer)) if sent(&answer.item, run)),
        "the lost try sent {run}: {answer:?}"
    );

    let batch = batch_of(vec![keyed_item(&fixture, "batch", 0)]);
    let run = batch.prepared().items[0].task_run_id;
    let ends = end_run(&fixture, run);
    let answer = called(&on, batch, Step::CommitThenLoseReply, ends).await;
    assert!(
        matches!(&answer, Ok(Ok(answer)) if answer.items.iter().all(|item| sent(item, run))),
        "the lost try sent the batch of {run}: {answer:?}"
    );
}

#[tokio::test]
async fn a_keyed_send_whose_key_moves_to_the_run_of_another_caller_answers_its_own_run() {
    let (fixture, on) = tasks().await;
    let item = keyed_item(&fixture, "moved", 0);
    let send = send_of(&item);
    let run = send.task_run_id().uuid();
    let next = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let moves = end_run_then_send(&fixture, run, &next);
    let answer = called(&on, send, Step::CommitThenLoseReply, moves).await;
    assert!(
        matches!(&answer, Ok(Ok(answer)) if sent(&answer.item, run)),
        "the lost try sent {run}: {answer:?}"
    );
}

#[tokio::test]
async fn a_keyed_send_whose_deadline_passes_or_whose_id_gets_old_before_the_next_try_answers_its_own_run(
) {
    let (fixture, on) = tasks().await;
    let mut item = keyed_item(&fixture, "deadline", 3_600);
    item.deadline = Some(TaskSendDeadline::At {
        instant: fixture.db_now().await + Duration::from_secs(60),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let send = send_of(&item);
    let run = send.task_run_id().uuid();
    let passes = clock_moves(&fixture, Duration::from_secs(90));
    let answer = called(&on, send, Step::CommitThenLoseReply, passes).await;
    assert!(
        matches!(&answer, Ok(Ok(answer)) if sent(&answer.item, run)),
        "the lost try sent {run} before its deadline: {answer:?}"
    );

    let send = send_of(&keyed_item(&fixture, "old id", 3_600));
    let run = send.task_run_id().uuid();
    let gets_old = clock_moves(&fixture, LONG_RETRY);
    let answer = called(&on, send, Step::CommitThenLoseReply, gets_old).await;
    assert!(
        matches!(&answer, Ok(Ok(answer)) if sent(&answer.item, run)),
        "the lost try sent {run} with a right clock: {answer:?}"
    );
}

/// A batch whose keyed item was answered with a run of an earlier call. That
/// run ends, and its key moves to another request, before the next try: what
/// the lost try answered cannot be known any more.
#[tokio::test]
async fn a_batch_whose_lost_answer_cannot_be_known_any_more_answers_that_its_outcome_is_unknown() {
    let (fixture, on) = tasks().await;
    let keyed = keyed_item(&fixture, "replayed", 0);
    let earlier = send_of(&keyed);
    let earlier_run = earlier.task_run_id().uuid();
    let _sent = called_once(&on, earlier).await.expect("the earlier call");
    let batch = batch_of(vec![keyed, plain_item(&fixture, "{}")]);
    let LostReplyRepair::Repeat(lost) = batch.lost_reply() else {
        panic!("a batch is repaired by its record");
    };
    let mut other = keyed_item(&fixture, "replayed", 0);
    other.plain_input = b"{\"other\":1}".to_vec();
    let other = prepare_task_send(&other, &PrepareSendConfig::default()).expect("a valid send");
    let moves = end_run_then_send(&fixture, earlier_run, &other);

    let answer = called(&on, batch, Step::CommitThenLoseReply, moves).await;
    let text = lost.text().as_str().to_owned();
    let unknown = RefusalKind::OutcomeUnknown {
        why: WhyUnknown::ReplyLost,
        lost_call: lost,
    };
    assert!(
        matches!(&answer, Ok(Err(refusal)) if refusal.kind == unknown),
        "a send has no answer that its outcome cannot be known: {answer:?}"
    );
    let repeat = Repeat::of_text(&text).expect("the text of the lost call");
    let repeated = called_once(&on, repeat).await;
    assert!(
        matches!(&repeated, Err(refusal) if matches!(refusal.kind, RefusalKind::OutcomeUnknowable { .. })),
        "a later repeat says that it cannot be known: {repeated:?}"
    );
}

/// Whether `answer` says that the clock of the client is wrong.
fn clock_refused<A>(answer: &Result<A, Refusal>) -> bool {
    matches!(
        answer,
        Err(refusal) if refusal.kind == RefusalKind::Deploy(DeployCode::ClientClockSkewTooLarge)
    )
}

/// The clock of the client is right: the ids are old, because the calls
/// retried a fault for six minutes. The same ids made now are of a client
/// whose clock is wrong.
#[tokio::test]
async fn a_send_a_batch_and_a_task_rerun_that_retried_for_six_minutes_are_written() {
    let (fixture, on) = tasks().await;
    let source = failed_task_run(&fixture).await;
    let send = send_of(&plain_item(&fixture, "{}"));
    let batch = batch_of(vec![plain_item(&fixture, "{}")]);
    let request = TaskRerunRequest::new(source, fixture.period_14d_class, "again");
    let rerun = RerunTaskRun::prepare(request, "plain_task".to_owned()).expect("a valid rerun");
    let _now = fixture.advance_clock(LONG_RETRY).await;
    assert!(clock_refused(&called_once(&on, send.clone()).await));
    assert!(clock_refused(&called_once(&on, batch.clone()).await));
    assert!(clock_refused(&called_once(&on, rerun.clone()).await));

    let run = send.task_run_id().uuid();
    let answer = called_once(&on, send.retried_for(LONG_RETRY)).await;
    assert!(
        matches!(&answer, Ok(answer) if sent(&answer.item, run)),
        "the send of {run}: {answer:?}"
    );
    let run = batch.prepared().items[0].task_run_id;
    let answer = called_once(&on, batch.retried_for(LONG_RETRY)).await;
    assert!(
        matches!(&answer, Ok(answer) if answer.items.iter().all(|item| sent(item, run))),
        "the batch of {run}: {answer:?}"
    );
    let run = rerun.new_run().uuid();
    let answer = called_once(&on, rerun.retried_for(LONG_RETRY)).await;
    assert!(
        matches!(
            &answer,
            Ok(TaskRerunAnswer::Enqueued { new_task_run_id, .. }) if *new_task_run_id == run
        ),
        "the rerun {run}: {answer:?}"
    );
}

/// The new run of the lost try holds the one place of the run limit, so the
/// next try must find it: the limit has no place for a second one.
#[tokio::test]
async fn a_keyed_rerun_of_a_limited_run_whose_reply_is_lost_answers_its_own_run() {
    let (fixture, on) = tasks().await;
    let class = fixture.period_14d_class;
    let mut item = TaskSendItem::new("refuse_whole_task", class, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    let source = failed_run_of(&fixture, &item).await;
    let mut request = TaskRerunRequest::new(source, class, "again");
    request.once = Some(SendOnce::new("rerun", 3_600).expect("a key"));
    let rerun =
        RerunTaskRun::prepare(request, "refuse_whole_task".to_owned()).expect("a valid rerun");
    let run = rerun.new_run().uuid();
    let nothing = std::future::ready(());
    let answer = called(&on, rerun, Step::CommitThenLoseReply, nothing).await;
    assert!(
        matches!(
            &answer,
            Ok(Ok(TaskRerunAnswer::AlreadyApplied { new_task_run_id, .. })) if *new_task_run_id == run
        ),
        "the lost try made {run}: {answer:?}"
    );
}

fn keyed_start(h: &GraphTestHarness, key: &str, keep_seconds: u64) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(GRAPH, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(SendOnce::new(key, keep_seconds).expect("a key"));
    item
}

fn start_of(item: &WorkflowStartItem) -> StartWorkflow {
    let prepared = prepare_workflow_start(item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    StartWorkflow::of_prepared(prepared, WorkflowForm::Graph).expect("a start")
}

fn start_batch_of(items: Vec<WorkflowStartItem>) -> StartWorkflowBatch {
    let prepared = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a valid start batch");
    StartWorkflowBatch::of_prepared(prepared, WorkflowForm::Graph).expect("a start batch")
}

fn started(item: &StartWorkflowItemOutcome, run: Uuid) -> bool {
    matches!(
        item,
        StartWorkflowItemOutcome::Started { workflow_run_id, .. } if *workflow_run_id == run
    )
}

/// The workflow run `run` ends.
async fn end_workflow_run(h: &GraphTestHarness, run: Uuid) {
    let status: String = h
        .db
        .client()
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&run, &h.workflow_class_id],
        )
        .await
        .expect("end the workflow run")
        .get(0);
    assert_eq!(status, "ENDED");
}

#[tokio::test]
async fn a_keyed_start_and_a_keyed_start_batch_whose_run_ends_before_the_next_try_answer_their_own_run(
) {
    let h = harness().await;
    let on = connected(&h).await;
    let start = start_of(&keyed_start(&h, "one", 0));
    let run = start.prepared().workflow_run_id;
    let ends = end_workflow_run(&h, run);
    let answer = called(&on, start, Step::CommitThenLoseReply, ends).await;
    assert!(
        matches!(&answer, Ok(Ok(answered)) if started(&answered.answer.item, run)),
        "the lost try started {run}: {answer:?}"
    );

    let batch = start_batch_of(vec![keyed_start(&h, "batch", 0)]);
    let run = batch.prepared().items[0].workflow_run_id;
    let ends = end_workflow_run(&h, run);
    let answer = called(&on, batch, Step::CommitThenLoseReply, ends).await;
    assert!(
        matches!(
            &answer,
            Ok(Ok(answered)) if answered.answer.items.iter().all(|item| started(item, run))
        ),
        "the lost try started the batch of {run}: {answer:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_keyed_start_whose_deadline_passes_before_the_next_try_answers_its_own_run() {
    let h = harness().await;
    h.install_test_clock().await;
    let on = connected(&h).await;
    let mut item = keyed_start(&h, "deadline", 3_600);
    item.deadline = WorkflowStartDeadline::At(chrono::Utc::now() + Duration::from_secs(60));
    let start = start_of(&item);
    let run = start.prepared().workflow_run_id;
    let passes = h.advance_clock(90);
    let answer = called(&on, start, Step::CommitThenLoseReply, passes).await;
    assert!(
        matches!(&answer, Ok(Ok(answered)) if started(&answered.answer.item, run)),
        "the lost try started {run} before its deadline: {answer:?}"
    );
    h.teardown().await;
}

/// As the test of the sends, for the three calls that make a workflow run.
#[tokio::test]
async fn a_start_a_start_batch_and_a_workflow_rerun_that_retried_for_six_minutes_are_written() {
    let h = harness().await;
    h.install_test_clock().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let item = WorkflowStartItem::new(GRAPH, Some(1), h.workflow_class_id, b"{}".to_vec());
    let start = start_of(&item);
    let batch = start_batch_of(vec![item]);
    let request = rerun_request(&h, source, RerunKey::Unkeyed);
    let new_run = request.command_id;
    let definition = WorkflowDefinition {
        workflow_name: DURABLE.to_owned(),
        version: 1,
        form: WorkflowForm::DurableFunction,
    };
    let rerun = RerunWorkflowRun::new(request, definition).expect("a valid rerun");
    h.advance_clock(360).await;
    assert!(clock_refused(&called_once(&on, start.clone()).await));
    assert!(clock_refused(&called_once(&on, batch.clone()).await));
    assert!(clock_refused(&called_once(&on, rerun.clone()).await));

    let run = start.prepared().workflow_run_id;
    let answer = called_once(&on, start.retried_for(LONG_RETRY)).await;
    assert!(
        matches!(&answer, Ok(answered) if started(&answered.answer.item, run)),
        "the start of {run}: {answer:?}"
    );
    let run = batch.prepared().items[0].workflow_run_id;
    let answer = called_once(&on, batch.retried_for(LONG_RETRY)).await;
    assert!(
        matches!(
            &answer,
            Ok(answered) if answered.answer.items.iter().all(|item| started(item, run))
        ),
        "the start batch of {run}: {answer:?}"
    );
    let answer = called_once(&on, rerun.retried_for(LONG_RETRY)).await;
    assert!(
        matches!(
            answer.as_ref().map(|answered| &answered.answer),
            Ok(WorkflowRerunAnswer::Started { workflow_run_id, .. }) if *workflow_run_id == new_run
        ),
        "the rerun {new_run}: {answer:?}"
    );
    h.teardown().await;
}
