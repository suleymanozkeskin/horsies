//! The operation `ReplayTest` on real live runs: the body of the app code
//! runs over their journals, with no side effect.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use uuid::Uuid;

use crate::live_check::replay_test::{
    ReplayCouldNotTestReason, ReplayReachedStep, ReplayReport, ReplayTest,
};
use perennial_core_durable::durable::database_step::{
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTx,
};
use perennial_core_durable::durable::invalid_call::InvalidDurableCall;
use perennial_core_durable::durable::segments::NewSegmentError;
use perennial_core_durable::durable::tests::{flaky_retry_options, DurableFixture};
use perennial_core_durable::durable::{
    run_hosted_wake_up, DeferredCallCause, DurableBodyError, DurableBodyResult,
    DurableChildRequest, DurableRunOptions, DurableStepOutcome, DurableTaskRequest,
    DurableTurnOutcome, InlineStepConfig, StepRetry,
};
use perennial_core_durable::host::{
    AppCode, AppCodeParts, DatabaseStepBody, DatabaseStepCall, DatabaseStepFuture, DurableBody,
    DurableBodyFuture, DurableContextHandle, HostedCode, InlineStepCall, WorkflowCode,
    WorkflowCodeKey,
};
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::TEST_DURABLE_SEGMENT_STEPS;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks, TaskError};
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::refusal::{RefusalKind, RegisteredName};
use perennial_core_operations::operations::ops::REPLAY_RUNS_MAXIMUM;
use perennial_core_operations::operations::{dispatch, CallMode};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;

const PARENT: &str = "dur.parent";
const CHILD: &str = "dur.child";
const RECORDED_TASK: &str = "work.echo";
const CHANGED_TASK: &str = "work.inline";
const INLINE_TASK: &str = "work.inline";
const DATABASE_TASK: &str = "work.db";

/// A body that runs `task` as a queued step, then completes.
fn step_body(task: &'static str) -> Arc<dyn DurableBody> {
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            ctx.run_step(DurableTaskRequest::new(task, b"\"x\"".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    })
}

/// How each attempt of a registered step body ends.
#[derive(Debug, Clone, Copy)]
enum AttemptEnd {
    Succeeds,
    /// The declared failure `FLAKY`, which the steps of these tests retry
    /// after 60 s.
    IsFlaky,
}

/// The registered bodies of `work.inline` and `work.db`. Each run of one of
/// them adds 1 to `runs`.
#[derive(Clone)]
struct StepBodies {
    runs: Arc<AtomicUsize>,
    end: AttemptEnd,
}

impl StepBodies {
    fn that_end(end: AttemptEnd) -> Self {
        Self {
            runs: Arc::new(AtomicUsize::new(0)),
            end,
        }
    }

    fn runs(&self) -> usize {
        self.runs.load(Ordering::SeqCst)
    }
}

impl AsyncTaskFn for StepBodies {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let _before = self.runs.fetch_add(1, Ordering::SeqCst);
        let result = match self.end {
            AttemptEnd::Succeeds => RawTaskResult::Ok(ResultBlocks::from_vec(b"1".to_vec())),
            AttemptEnd::IsFlaky => RawTaskResult::Err(
                TaskError::custom("FLAKY", "the attempt failed").expect("a custom code"),
            ),
        };
        Box::pin(async move { result })
    }
}

impl DatabaseStepBody for StepBodies {
    fn run<'a, 'tx>(
        &self,
        _tx: DatabaseStepTx<'a, 'tx>,
        _plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let _before = self.runs.fetch_add(1, Ordering::SeqCst);
        let result = match self.end {
            AttemptEnd::Succeeds => Ok(b"1".to_vec()),
            AttemptEnd::IsFlaky => Err(DatabaseStepBodyError::Declared {
                error_code: "FLAKY".to_owned(),
                error_message: None,
                error_data: None,
            }),
        };
        Box::pin(async move { result })
    }
}

fn code_with(body: Option<Arc<dyn DurableBody>>) -> Arc<AppCode> {
    code_with_steps(body, None)
}

fn code_with_steps(body: Option<Arc<dyn DurableBody>>, steps: Option<&StepBodies>) -> Arc<AppCode> {
    let mut tasks = TaskRegistry::new();
    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    if let Some(steps) = steps {
        let inline = RegisteredTask::Async {
            task: Arc::new(steps.clone()),
            metadata: TaskMetadata::default(),
        };
        tasks
            .register(INLINE_TASK, inline)
            .expect("the task registers");
        let name = RegisteredName::new(DATABASE_TASK.to_owned()).expect("a name");
        let _none = database_steps.insert(name, Arc::new(steps.clone()));
    }
    let mut workflows = WorkflowCode::new();
    if let Some(body) = body {
        workflows
            .register_durable(
                WorkflowCodeKey {
                    name: RegisteredName::new(PARENT.to_owned()).expect("a name"),
                    version: WorkflowVersionNumber::new(1).expect("a version"),
                },
                body,
            )
            .expect("the body registers");
    }
    Arc::new(AppCode::new(AppCodeParts {
        tasks,
        database_steps,
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    }))
}

/// Starts a parent run and runs its first wake-up with the recorded body, so
/// that it is live with one recorded step.
async fn live_run(fx: &DurableFixture) -> Uuid {
    live_run_of(fx, code_with(None), step_body(RECORDED_TASK).as_ref()).await
}

/// Starts a parent run and runs its first wake-up with `body` on the code
/// `recorded`, so that it is live with the steps that the body recorded.
async fn live_run_of(fx: &DurableFixture, recorded: Arc<AppCode>, body: &dyn DurableBody) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    wake_up_of(fx, recorded, body).await;
    run
}

/// Runs the next wake-up of the parent run with `body` on the code `recorded`. The
/// run stays live.
async fn wake_up_of(fx: &DurableFixture, recorded: Arc<AppCode>, body: &dyn DurableBody) {
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let report = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &options,
        HostedCode::of_test(recorded),
        body,
    )
    .await
    .expect("the wake-up runs");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Suspend { .. } | DurableTurnOutcome::Yield { .. }
        ),
        "{:?}",
        report.outcome
    );
}

fn definitions() -> Arc<perennial_core_model::core::declarations::AppDefinitions> {
    let mut definitions = crate::client::client_core::tests::empty_definitions();
    let version_of =
        |name: &str| perennial_core_model::core::declarations::WorkflowVersionDeclaration {
            workflow_name: name.to_owned(),
            version: 1,
            wake_up_queue: "default".to_owned(),
            wake_up_priority: 50,
            execution_mode: perennial_core_model::core::task::execution::ExecutionMode::Isolated,
            run_limit: None,
            run_deadline: perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
            body: perennial_core_model::core::declarations::WorkflowVersionBody::DurableFunction {
                segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                observed_definitions: Vec::new(),
                sent_definitions: Vec::new(),
            },
            run_hooks: Vec::new(),
            step_definitions: Vec::new(),
            signals: Vec::new(),
            retention: None,
        };
    definitions.workflow_versions = vec![version_of(PARENT), version_of(CHILD)];
    Arc::new(definitions)
}

async fn replay(
    fx: &DurableFixture,
    code: Arc<AppCode>,
    max_runs: u32,
) -> Result<ReplayReport, perennial_core_model::refusal::Refusal> {
    let connected = Connected::for_test_url(fx.db.url()).await;
    dispatch(
        &connected,
        ReplayTest::new(code, definitions(), max_runs),
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
}

async fn journal_size(fx: &DurableFixture) -> (i64, i64) {
    let steps: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps",
            &[],
        )
        .await
        .expect("the steps")
        .get(0);
    let runs: i64 = fx
        .db
        .client()
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
        .await
        .expect("the task runs")
        .get(0);
    (steps, runs)
}

/// The body that recorded the journal replays clean, and the replay writes no
/// row.
#[tokio::test]
async fn an_unchanged_body_replays_clean_and_writes_nothing() {
    let fx = DurableFixture::new().await;
    let _run = live_run(&fx).await;
    let before = journal_size(&fx).await;
    let report = replay(&fx, code_with(Some(step_body(RECORDED_TASK))), 10)
        .await
        .expect("the replay runs");
    assert_eq!((report.tested, report.not_tested), (1, 0));
    assert!(report.clean(), "{report:?}");
    assert_eq!(journal_size(&fx).await, before, "the replay wrote a row");
}

/// The bodies of a parent that waits for its child, and of that child, which waits for
/// `task`.
fn code_of_a_family(task: &'static str) -> Arc<AppCode> {
    let parent: Arc<dyn DurableBody> =
        Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
            Box::pin(async move {
                ctx.run_child(DurableChildRequest::new(CHILD, b"{}".to_vec()))
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        });
    let mut workflows = WorkflowCode::new();
    for (name, body) in [(PARENT, parent), (CHILD, step_body(task))] {
        let key = WorkflowCodeKey {
            name: RegisteredName::new(name.to_owned()).expect("a name"),
            version: WorkflowVersionNumber::new(1).expect("a version"),
        };
        workflows
            .register_durable(key, body)
            .expect("the body registers");
    }
    Arc::new(AppCode::new(AppCodeParts {
        tasks: TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    }))
}

/// Starts a parent run and runs the first wake-up of it and of its child, so that
/// both are live with one recorded step. Gives the child.
async fn live_family(fx: &DurableFixture) -> Uuid {
    let code = code_of_a_family(RECORDED_TASK);
    let parent = fx.start_parent(b"{}").await;
    for (route, version, name) in [
        (fx.parent_route_id, fx.parent_vid, PARENT),
        (fx.child_route_id, fx.child_vid, CHILD),
    ] {
        let key = WorkflowCodeKey {
            name: RegisteredName::new(name.to_owned()).expect("a name"),
            version: WorkflowVersionNumber::new(1).expect("a version"),
        };
        let body = Arc::clone(&code.workflows().durable_code(&key).expect("the body").body);
        let begun = fx.claim_and_begin(route, version).await;
        let report = run_hosted_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(fx.db.url()),
            HostedCode::of_test(Arc::clone(&code)),
            body.as_ref(),
        )
        .await
        .expect("the wake-up runs");
        assert!(
            matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
            "{name}: {:?}",
            report.outcome
        );
    }
    fx.db
        .client()
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
            &[&parent],
        )
        .await
        .expect("the child run")
        .get(0)
}

/// Promise of the replay test: it tests each live run, also a child run. A child reads
/// the origin of its root too.
#[tokio::test]
async fn a_live_child_run_is_tested_beside_its_parent() {
    let fx = DurableFixture::new().await;
    let child = live_family(&fx).await;

    let same = replay(&fx, code_of_a_family(RECORDED_TASK), 10)
        .await
        .expect("the replay runs");
    assert_eq!((same.tested, same.not_tested), (2, 0), "{same:?}");
    assert!(same.clean(), "{same:?}");

    let changed = replay(&fx, code_of_a_family(CHANGED_TASK), 10)
        .await
        .expect("the replay runs");
    assert_eq!(changed.tested, 2, "{changed:?}");
    let [group] = changed.groups.as_slice() else {
        panic!("one group of one difference, got {:?}", changed.groups);
    };
    assert_eq!(group.workflow_name, CHILD);
    assert_eq!(group.runs, [child]);
}

/// A changed body quarantines its live run at the first difference: the
/// group names the workflow, the version and the difference.
#[tokio::test]
async fn a_changed_body_gives_a_group_with_the_first_difference() {
    let fx = DurableFixture::new().await;
    let run = live_run(&fx).await;
    let before = journal_size(&fx).await;
    let report = replay(&fx, code_with(Some(step_body(CHANGED_TASK))), 10)
        .await
        .expect("the replay runs");
    assert_eq!(report.tested, 1);
    assert!(!report.clean());
    let [group] = report.groups.as_slice() else {
        panic!("one group of one difference, got {:?}", report.groups);
    };
    assert_eq!(
        (group.workflow_name.as_str(), group.workflow_version),
        (PARENT, 1)
    );
    assert_eq!((group.total, group.runs.as_slice()), (1, [run].as_slice()));
    assert!(
        group.first_difference.contains(CHANGED_TASK) || group.first_difference.contains("step"),
        "{}",
        group.first_difference
    );
    assert!(report.could_not_test.is_empty());
    assert_eq!(journal_size(&fx).await, before, "the replay wrote a row");
}

/// A replay test reports and changes nothing. So the body of a run that does not fit
/// sees a suspend, at the call that differs and at each later one: a client logs no
/// failure of the body. The test writes one record for the run.
#[tokio::test]
async fn a_run_that_does_not_fit_gives_one_record_and_its_body_sees_a_suspend() {
    let fx = DurableFixture::new().await;
    let run = live_run(&fx).await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_by_the_body = Arc::clone(&seen);
    let body: Arc<dyn DurableBody> =
        Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let seen = Arc::clone(&seen_by_the_body);
            Box::pin(async move {
                assert!(ctx.is_replay_test());
                for _ in 0..2 {
                    let request = DurableTaskRequest::new(CHANGED_TASK, b"\"x\"".to_vec());
                    let suspended = matches!(
                        ctx.run_step(request).await,
                        Err(DurableBodyError::Suspend(_))
                    );
                    seen.lock().expect("the replies").push(suspended);
                }
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        });
    let capture = perennial_core_store::test_support::LogCapture::new();
    let capturing = capture.set_default();

    let report = replay(&fx, code_with(Some(body)), 10)
        .await
        .expect("the replay runs");

    drop(capturing);
    assert_eq!(report.groups.len(), 1, "{report:?}");
    assert_eq!(*seen.lock().expect("the replies"), [true, true]);
    let records = capture.lines_starting(
        tracing::Level::WARN,
        "the replay test changed nothing and found: the run does not fit this build",
    );
    let [record] = records.as_slice() else {
        panic!("one record for the run, got {records:?}");
    };
    let run = run.to_string();
    assert_eq!(record.field("workflow_run_id"), Some(run.as_str()));
}

/// The kind of a step that runs inside its wake-up.
#[derive(Debug, Clone, Copy)]
enum StepInWakeUp {
    Inline,
    Database,
}

/// Runs the registered step body of `kind` as a step.
async fn run_step_in_wake_up(
    ctx: &DurableContextHandle,
    kind: StepInWakeUp,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let retry = StepRetry::from_stored_options(&flaky_retry_options(1, 60));
    match kind {
        StepInWakeUp::Inline => {
            ctx.run_inline_step(InlineStepCall {
                task_name: INLINE_TASK.to_owned(),
                plain_input: b"{}".to_vec().into(),
                config: InlineStepConfig {
                    retry,
                    ..InlineStepConfig::default()
                },
                end_hooks: Vec::new(),
            })
            .await
        }
        StepInWakeUp::Database => {
            ctx.run_database_step(DatabaseStepCall {
                task_name: DATABASE_TASK.to_owned(),
                plain_input: b"{}".to_vec().into(),
                config: DatabaseStepConfig {
                    retry,
                    ..DatabaseStepConfig::default()
                },
                end_hooks: Vec::new(),
            })
            .await
        }
    }
}

/// A body that runs a step of `kind`, then a queued step.
fn body_with_a_step_in_its_wake_up(kind: StepInWakeUp) -> Arc<dyn DurableBody> {
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _ended = run_step_in_wake_up(&ctx, kind).await?;
            ctx.run_step(DurableTaskRequest::new(RECORDED_TASK, b"\"x\"".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    })
}

/// Asserts that the replay of the one live run with `code` is clean, runs no
/// step body and writes no row.
async fn assert_replays_clean_without_a_step(
    fx: &DurableFixture,
    code: Arc<AppCode>,
    steps: &StepBodies,
    kind: StepInWakeUp,
) {
    let (rows, runs) = (journal_size(fx).await, steps.runs());
    let report = replay(fx, code, 10).await.expect("the replay runs");
    assert!(report.clean(), "{kind:?}: {report:?}");
    assert_eq!(report.tested, 1, "{kind:?}");
    assert_eq!(steps.runs(), runs, "{kind:?}: the replay ran a step body");
    assert_eq!(
        journal_size(fx).await,
        rows,
        "{kind:?}: the replay wrote a row"
    );
}

/// An inline step and a database step that ended are read from their record,
/// as every other recorded step.
#[tokio::test]
async fn a_step_that_ended_inside_its_wake_up_replays_clean() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let steps = StepBodies::that_end(AttemptEnd::Succeeds);
        let body = body_with_a_step_in_its_wake_up(kind);
        let code = code_with_steps(Some(Arc::clone(&body)), Some(&steps));
        let _run = live_run_of(&fx, Arc::clone(&code), body.as_ref()).await;
        assert_eq!(steps.runs(), 1, "{kind:?}");
        assert_replays_clean_without_a_step(&fx, code, &steps, kind).await;
    }
}

/// The next attempt of an open step belongs to a wake-up: the replay ends at
/// the step.
#[tokio::test]
async fn a_step_that_waits_for_its_next_attempt_replays_clean_and_starts_no_attempt() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let steps = StepBodies::that_end(AttemptEnd::IsFlaky);
        let body = body_with_a_step_in_its_wake_up(kind);
        let code = code_with_steps(Some(Arc::clone(&body)), Some(&steps));
        let _run = live_run_of(&fx, Arc::clone(&code), body.as_ref()).await;
        assert_eq!(steps.runs(), 1, "{kind:?}");
        assert_replays_clean_without_a_step(&fx, code, &steps, kind).await;
    }
}

/// A body that records the time and yields.
fn records_the_time() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _now = ctx.now().await?;
            Ok(DurableBodyResult::Yield)
        })
    })
}

/// A deploy that adds an inline step or a database step after the recorded
/// steps quarantines no run.
#[tokio::test]
async fn a_new_step_inside_the_wake_up_after_the_recorded_steps_replays_clean() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let _run = live_run_of(&fx, code_with(None), records_the_time().as_ref()).await;
        let steps = StepBodies::that_end(AttemptEnd::Succeeds);
        let body: Arc<dyn DurableBody> =
            Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
                Box::pin(async move {
                    let _now = ctx.now().await?;
                    let _ended = run_step_in_wake_up(&ctx, kind).await?;
                    Ok(DurableBodyResult::Completed(b"{}".to_vec()))
                })
            });
        let code = code_with_steps(Some(body), Some(&steps));
        assert_replays_clean_without_a_step(&fx, code, &steps, kind).await;
    }
}

/// A run that no wake-up began yet replays clean when the first call of its
/// body is an inline or a database step.
#[tokio::test]
async fn a_run_whose_first_call_is_a_step_inside_the_wake_up_replays_clean_before_it_begins() {
    let fx = DurableFixture::new().await;
    let _not_begun = fx.start_parent(b"{}").await;
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let steps = StepBodies::that_end(AttemptEnd::Succeeds);
        let code = code_with_steps(Some(body_with_a_step_in_its_wake_up(kind)), Some(&steps));
        assert_replays_clean_without_a_step(&fx, code, &steps, kind).await;
    }
}

/// A step that ended needs no body: a build that has none for its task reads
/// the record, in the replay test as in a wake-up.
#[tokio::test]
async fn an_ended_step_whose_body_the_build_does_not_have_replays_clean() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let steps = StepBodies::that_end(AttemptEnd::Succeeds);
        let body = body_with_a_step_in_its_wake_up(kind);
        let _run = live_run_of(&fx, code_with_steps(None, Some(&steps)), body.as_ref()).await;
        assert_replays_clean_without_a_step(&fx, code_with(Some(body)), &steps, kind).await;
    }
}

/// The task of a step of `kind`.
const fn task_of(kind: StepInWakeUp) -> &'static str {
    match kind {
        StepInWakeUp::Inline => INLINE_TASK,
        StepInWakeUp::Database => DATABASE_TASK,
    }
}

/// Asserts that the replay on a build with `body` and with no step body
/// reports `run`, the one live run: the first difference names the task of the
/// step. The replay writes no row.
async fn assert_the_missing_body_is_the_difference(
    fx: &DurableFixture,
    run: Uuid,
    body: Arc<dyn DurableBody>,
    kind: StepInWakeUp,
) {
    let rows = journal_size(fx).await;
    let report = replay(fx, code_with(Some(body)), 10)
        .await
        .expect("the replay runs");
    let [group] = report.groups.as_slice() else {
        panic!("{kind:?}: one group of one difference, got {report:?}");
    };
    assert_eq!(
        (group.total, group.runs.as_slice()),
        (1, [run].as_slice()),
        "{kind:?}"
    );
    let missing = format!("no registered body for the step task {}", task_of(kind));
    assert!(
        group.first_difference.contains(&missing),
        "{kind:?}: {}",
        group.first_difference
    );
    assert_eq!(
        journal_size(fx).await,
        rows,
        "{kind:?}: the replay wrote a row"
    );
}

/// A step that has to run needs its body: a new step of a run that no wake-up
/// began, and the next attempt of an open step. A build that has no body for
/// its task would quarantine the run there, so the replay test reports the run.
#[tokio::test]
async fn a_step_that_has_to_run_and_has_no_body_in_the_build_is_a_difference() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let body = body_with_a_step_in_its_wake_up(kind);

        let fx = DurableFixture::new().await;
        let not_begun = fx.start_parent(b"{}").await;
        assert_the_missing_body_is_the_difference(&fx, not_begun, Arc::clone(&body), kind).await;

        let fx = DurableFixture::new().await;
        let steps = StepBodies::that_end(AttemptEnd::IsFlaky);
        let recorded = code_with_steps(None, Some(&steps));
        let waits_for_a_retry = live_run_of(&fx, recorded, body.as_ref()).await;
        assert_the_missing_body_is_the_difference(&fx, waits_for_a_retry, body, kind).await;
    }
}

/// Whether a body asks for a new segment while its queued step is open.
#[derive(Debug, Clone, Copy)]
enum EarlySegment {
    NotAsked,
    Asked,
}

/// A body that starts a queued step, asks for a new segment or not, and
/// records the time.
fn starts_a_step_and_records_the_time(early: EarlySegment) -> Arc<dyn DurableBody> {
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _open = ctx
                .start_step(DurableTaskRequest::new(RECORDED_TASK, b"\"x\"".to_vec()))
                .await?;
            match early {
                EarlySegment::NotAsked => {}
                EarlySegment::Asked => match ctx.new_segment(b"{}".to_vec(), None) {
                    Err(DurableBodyError::NewSegment(_)) => {}
                    ended => return ended,
                },
            }
            let _now = ctx.now().await?;
            Ok(DurableBodyResult::Yield)
        })
    })
}

/// A refused `new_segment` is a recorded call. A deploy that adds one before a
/// recorded step quarantines the run, so the replay reports it.
#[tokio::test]
async fn a_refused_new_segment_that_a_build_adds_before_a_recorded_step_is_a_difference() {
    let fx = DurableFixture::new().await;
    let recorded = starts_a_step_and_records_the_time(EarlySegment::NotAsked);
    let _run = live_run_of(&fx, code_with(None), recorded.as_ref()).await;
    let unchanged = replay(&fx, code_with(Some(recorded)), 10)
        .await
        .expect("the replay runs");
    assert!(unchanged.clean(), "{unchanged:?}");

    let changed = starts_a_step_and_records_the_time(EarlySegment::Asked);
    let report = replay(&fx, code_with(Some(changed)), 10)
        .await
        .expect("the replay runs");
    let [group] = report.groups.as_slice() else {
        panic!("one group of one difference, got {report:?}");
    };
    assert!(
        group.first_difference.starts_with("step 2:"),
        "{}",
        group.first_difference
    );
}

/// A body that starts two queued steps, asks for a new segment or not, reads the
/// end of the first step, and gives its wake-up back.
fn reads_an_ended_step_beside_an_open_one(early: EarlySegment) -> Arc<dyn DurableBody> {
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let request = || DurableTaskRequest::new(RECORDED_TASK, b"\"x\"".to_vec());
            let first = ctx.start_step(request()).await?;
            let _open = ctx.start_step(request()).await?;
            match early {
                EarlySegment::NotAsked => {}
                EarlySegment::Asked => match ctx.new_segment(b"{}".to_vec(), None) {
                    Err(DurableBodyError::NewSegment(_)) => {}
                    ended => return ended,
                },
            }
            let _ended = ctx.await_step(first).await?;
            Ok(DurableBodyResult::Yield)
        })
    })
}

/// A refused `new_segment` after the recorded steps takes a step number, and the
/// replay test writes no record of it. The next call of the body reads the end of a
/// recorded step: that is no hole in the record, and no difference.
#[tokio::test]
async fn a_refused_new_segment_after_the_recorded_steps_is_no_difference() {
    let fx = DurableFixture::new().await;
    let recorded = reads_an_ended_step_beside_an_open_one(EarlySegment::NotAsked);
    let _run = live_run_of(&fx, code_with(None), recorded.as_ref()).await;
    let _ended = fx.complete_one_queued_task(b"1").await;
    wake_up_of(&fx, code_with(None), recorded.as_ref()).await;

    let changed = reads_an_ended_step_beside_an_open_one(EarlySegment::Asked);
    let report = replay(&fx, code_with(Some(changed)), 10)
        .await
        .expect("the replay runs");
    assert!(report.clean(), "{report:?}");
}

/// A version with no body in the app code is listed as one that could not be
/// tested, and the report is not clean.
#[tokio::test]
async fn a_version_with_no_body_could_not_be_tested() {
    let fx = DurableFixture::new().await;
    let run = live_run(&fx).await;
    let report = replay(&fx, code_with(None), 10)
        .await
        .expect("the replay runs");
    assert_eq!(report.tested, 0);
    let [group] = report.could_not_test.as_slice() else {
        panic!("one group, got {:?}", report.could_not_test);
    };
    assert_eq!(group.reason, ReplayCouldNotTestReason::NoBodyInThisBuild);
    assert_eq!(
        (group.step, group.total, group.runs.as_slice()),
        (ReplayReachedStep::NoStepReached, 1, [run].as_slice())
    );
    assert!(!report.clean());
}

/// A body that ends at once with the body error that `refusal` makes, before
/// its first call.
fn refusing_body(refusal: fn() -> DurableBodyError) -> Arc<dyn DurableBody> {
    Arc::new(move |_ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move { Err(refusal()) })
    })
}

/// A body that ends with a refused new segment, a returned workflow failure,
/// an invalid call or a deferred call lists its run under the reason of that
/// cause, at the first step (no recorded step was met). The four causes are
/// four reasons.
#[tokio::test]
async fn a_body_that_ends_with_a_refused_call_lists_its_run_under_the_reason_of_the_cause() {
    let refusals: [(fn() -> DurableBodyError, ReplayCouldNotTestReason); 4] = [
        (
            || {
                DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps {
                    open_steps: 1,
                })
            },
            ReplayCouldNotTestReason::BodyNewSegmentRefused,
        ),
        (
            || DurableBodyError::WorkflowFailed {
                error_code: "DECLINED".to_owned(),
                error_message: None,
                error_data: None,
            },
            ReplayCouldNotTestReason::BodyWorkflowFailed,
        ),
        (
            || DurableBodyError::InvalidCall(InvalidDurableCall::SleepNotAboveZero),
            ReplayCouldNotTestReason::BodyCallInvalid,
        ),
        (
            || DurableBodyError::CallDeferred {
                step_seq: 2,
                cause: DeferredCallCause::KeyMovedDuringCall { tries: 3 },
            },
            ReplayCouldNotTestReason::BodyCallDeferred,
        ),
    ];
    let fx = DurableFixture::new().await;
    let run = live_run(&fx).await;
    for (refusal, expected) in refusals {
        let report = replay(&fx, code_with(Some(refusing_body(refusal))), 10)
            .await
            .expect("the replay runs");
        let [group] = report.could_not_test.as_slice() else {
            panic!("one group, got {:?}", report.could_not_test);
        };
        assert_eq!(group.reason, expected);
        assert_eq!(
            (group.step, group.total, group.runs.as_slice()),
            (ReplayReachedStep::Step(1), 1, [run].as_slice())
        );
        assert!(!report.clean());
    }
}

/// Runs over `max_runs` are counted as not tested; a `max_runs` outside its
/// bounds is refused as an invalid call.
#[tokio::test]
async fn the_runs_over_max_runs_are_not_tested_and_a_max_outside_its_bounds_is_refused() {
    let fx = DurableFixture::new().await;
    let _first = live_run(&fx).await;
    let _second = fx.start_parent(b"{}").await;
    let report = replay(&fx, code_with(Some(step_body(RECORDED_TASK))), 1)
        .await
        .expect("the replay runs");
    assert_eq!((report.tested, report.not_tested), (1, 1));
    assert!(!report.clean(), "a run over max_runs is not tested");

    for refused in [0, REPLAY_RUNS_MAXIMUM + 1] {
        let refusal = replay(&fx, code_with(None), refused)
            .await
            .expect_err("a count outside the bounds is refused");
        assert_eq!(
            refusal.kind,
            RefusalKind::InvalidCall {
                code: perennial_core_model::catalog::InvalidCallCode::CountOutOfRange,
                field: perennial_core_model::refusal::CallField::MaxRuns,
            },
            "{refusal:?}"
        );
    }
}
