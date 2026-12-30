//! The wire calls that run registered step bodies, on real wake-ups:
//! `RunInlineStep`, `RunDatabaseStep` and `StepStatement`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use super::database_step::{DatabaseStepBodyError, DatabaseStepConfig};
use super::tests::DurableFixture;
use super::{
    run_hosted_wake_up, DurableBodyResult, DurableRunOptions, DurableStepOutcome,
    DurableTurnOutcome, DurableWakeUpReport, InlineStepConfig,
};
use crate::durable::database_step::DatabaseStepTx;
use crate::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use crate::host::step_statements::run_step_statement;
use crate::host::{
    current_attempt, AppCode, AppCodeParts, ContextAnswer, ContextCall, ContextReply,
    DatabaseStepBody, DatabaseStepCall, DatabaseStepFuture, DurableBody, DurableBodyFuture,
    DurableContextHandle, HostedCode, InlineStepCall, StepConnection, StepConnectionOpened,
    StepParam, StepRow, StepStatement, StepStatementFailure, StepStatementOutcome,
    StepStatementRefusal, StepTxToken, StepValue,
};
use perennial_core_db::db::{CommandCount, ParameterType, SizedValue, StatementFailure};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{AttemptPlace, RawTaskResult, RegisteredTask, ResultBlocks};
use perennial_core_model::refusal::{CallerStatementCause, RefusalKind, RegisteredName, TaskRunId};
use perennial_core_operations::operations::commands::run_commands::{CancelTaskRun, NoWait};
use perennial_core_operations::operations::commands::types::{CommandId, OperatorReason};
use perennial_core_operations::operations::sends::task_send::SendTask;
use perennial_core_operations::operations::CallOrigin;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::history::enqueue::{PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::{CapturedEvent, LogCapture};
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::signals::SignalMatchKey;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

pub(crate) const INLINE_TASK: &str = "work.inline";
pub(super) const DATABASE_TASK: &str = "work.db";
pub(crate) const SENT_TASK: &str = "work.echo";
const INLINE_OUTPUT: &[u8] = b"{\"y\":49}";
const WAKE_UP_WAIT: Duration = Duration::from_secs(30);

/// What the inline body saw of its attempt.
#[derive(Default)]
struct InlineSeen {
    runs: AtomicUsize,
    send_committed: Mutex<Option<bool>>,
    own_run_command: Mutex<Option<RefusalKind>>,
}

/// An inline step body: it sends a task and tries a command on its own run,
/// both through its attempt.
struct InlineBody {
    seen: Arc<InlineSeen>,
    task_class: i16,
}

impl AsyncTaskFn for InlineBody {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let args = args.to_vec();
        Box::pin(async move {
            self.seen.runs.fetch_add(1, Ordering::SeqCst);
            let attempt = current_attempt().expect("the inline step has an attempt in scope");
            let _input: serde_json::Value = serde_json::from_slice(&args).expect("a JSON input");
            let perennial_core_operations::client_calls::attempt::HeldFence::Here(
                CallOrigin::InlineStep(fence),
            ) = attempt.fence()
            else {
                panic!("an inline step has the inline step fence");
            };
            let own_task_run = fence.step_task_run.uuid();

            let item = TaskSendItem::new(SENT_TASK, self.task_class, b"{}".to_vec());
            let send = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("prepared");
            let sent = attempt.run_here(send).await;
            *self.seen.send_committed.lock().expect("lock") = Some(sent.is_ok());

            let cancel_own = NoWait(CancelTaskRun {
                run: TaskRunId::new(own_task_run),
                expected: perennial_core_operations::operations::reads::ExpectedDefinition::Any,
                scope: CancelScope::StopIfRunning,
                command_id: CommandId::mint().expect("the clock is in range"),
                reason: OperatorReason::new("a test".to_owned()).expect("a reason"),
            });
            let refused = attempt
                .run_here(cancel_own)
                .await
                .expect_err("the step's own task run is refused");
            *self.seen.own_run_command.lock().expect("lock") = Some(refused.kind);
            RawTaskResult::Ok(ResultBlocks::from_vec(INLINE_OUTPUT.to_vec()))
        })
    }
}

pub(crate) fn app_with(
    tasks: TaskRegistry,
    database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
) -> Arc<AppCode> {
    Arc::new(AppCode::new(AppCodeParts {
        tasks,
        database_steps,
        workflows: crate::host::WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    }))
}

fn inline_registry(seen: &Arc<InlineSeen>, task_class: i16) -> TaskRegistry {
    let mut registry = TaskRegistry::new();
    registry
        .register(
            INLINE_TASK,
            RegisteredTask::Async {
                task: Arc::new(InlineBody {
                    seen: Arc::clone(seen),
                    task_class,
                }),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task registers");
    registry
}

pub(super) async fn run_with(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    code: &Arc<AppCode>,
    body: &dyn DurableBody,
) -> DurableWakeUpReport {
    wake_up_result(fx, begun, code, body)
        .await
        .expect("the wake-up runs")
}

/// Runs the wake-up `begun` and gives its report, or the database error that
/// ended it with no record.
async fn wake_up_result(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    code: &Arc<AppCode>,
    body: &dyn DurableBody,
) -> Result<DurableWakeUpReport, BrokerError> {
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let run = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &options,
        HostedCode::of_test(Arc::clone(code)),
        body,
    );
    tokio::time::timeout(WAKE_UP_WAIT, run)
        .await
        .expect("the wake-up ends within the wait of the test")
}

/// What a blocking inline step body read of its attempt on its thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BlockingInlineFacts {
    attempt: u32,
    max_retries: u32,
    fencing_token: u64,
    task_id_matches_fence: bool,
    worker_id: Option<i32>,
    retention_class_id: i16,
    has_cancel_signal: bool,
}

#[derive(Default)]
struct BlockingInlineSeen {
    facts: Mutex<Option<BlockingInlineFacts>>,
}

struct BlockingInlineBody {
    seen: Arc<BlockingInlineSeen>,
}

impl BlockingTaskFn for BlockingInlineBody {
    fn execute(&self, _args: &[u8]) -> RawTaskResult {
        let attempt = crate::host::running_body::run_work::run_task_attempt()
            .expect("a blocking inline step reads its attempt facts on its thread");
        let placed = match attempt.place() {
            AttemptPlace::Claimed(place) => Some((place.worker_id, place.retention_class_id)),
            AttemptPlace::TestRun(_) => None,
        };
        let held = current_attempt().expect("the attempt handle is in scope");
        let perennial_core_operations::client_calls::attempt::HeldFence::Here(
            CallOrigin::InlineStep(fence),
        ) = held.fence()
        else {
            panic!("an inline step has the inline step fence");
        };
        let cancel = crate::host::running_body::run_work::run_cancel_signal().is_ok();
        *self.seen.facts.lock().expect("lock") = Some(BlockingInlineFacts {
            attempt: attempt.attempt().get(),
            max_retries: attempt.max_retries().get(),
            fencing_token: attempt.fencing_token().value(),
            task_id_matches_fence: attempt.task_id() == fence.step_task_run.uuid(),
            worker_id: placed.map(|(worker, _)| worker),
            retention_class_id: placed.map_or(0, |(_, retention)| retention),
            has_cancel_signal: cancel,
        });
        RawTaskResult::Ok(ResultBlocks::from_vec(INLINE_OUTPUT.to_vec()))
    }
}

/// A blocking inline step body on a thread seat reads the real facts of its
/// attempt there: attempt 1, its retry budget, fencing token 1, the claimed
/// worker and retention class, and the cancel signal.
#[tokio::test]
async fn a_blocking_inline_step_body_reads_the_real_attempt_facts_on_its_thread() {
    let fx = DurableFixture::new().await;
    let seen = Arc::new(BlockingInlineSeen::default());
    let mut registry = TaskRegistry::new();
    registry
        .register(
            INLINE_TASK,
            RegisteredTask::Blocking {
                task: Arc::new(BlockingInlineBody {
                    seen: Arc::clone(&seen),
                }),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task registers");
    let code = app_with(registry, BTreeMap::new());
    let body = inline_then_echo(fx.start_parent(b"{}").await);
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &body,
    )
    .await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    let facts = seen
        .facts
        .lock()
        .expect("lock")
        .take()
        .expect("the blocking body ran");
    assert_eq!(facts.attempt, 1, "attempt");
    assert_eq!(facts.max_retries, 0, "max retries of a step without retry");
    assert_eq!(facts.fencing_token, 1, "fencing token of attempt 1");
    assert!(
        facts.task_id_matches_fence,
        "the task run is the fence's step task run"
    );
    assert_eq!(facts.worker_id, Some(fx.ids.worker_id), "the real worker");
    assert_ne!(facts.retention_class_id, 0, "the retention class is stored");
    assert!(
        facts.has_cancel_signal,
        "the body reads the cancel signal of its run"
    );
}

/// How long a blocking body goes on after its stop request.
const RUNS_ON: Duration = Duration::from_millis(300);

/// A blocking inline body that goes on for [`RUNS_ON`] after its stop
/// request, as code does that reads the request between two pieces of work.
struct BlockingBodyThatRunsOn {
    returned: Arc<AtomicBool>,
}

impl BlockingTaskFn for BlockingBodyThatRunsOn {
    fn execute(&self, _args: &[u8]) -> RawTaskResult {
        let stop = crate::host::running_body::run_work::run_cancel_signal()
            .expect("a blocking inline step reads its cancel signal on its thread");
        let give_up = std::time::Instant::now() + WAKE_UP_WAIT;
        while !stop.is_cancelled() && std::time::Instant::now() < give_up {
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(RUNS_ON);
        self.returned.store(true, Ordering::SeqCst);
        RawTaskResult::Ok(ResultBlocks::from_vec(INLINE_OUTPUT.to_vec()))
    }
}

/// A blocking inline body runs on after the timeout of its attempt: a thread
/// cannot be dropped. The step ends with `TASK_TIMEOUT` when the body
/// returned, not beside it.
#[tokio::test]
async fn a_blocking_inline_step_past_its_timeout_ends_after_its_body_returned() {
    let fx = DurableFixture::new().await;
    let returned = Arc::new(AtomicBool::new(false));
    let mut registry = TaskRegistry::new();
    registry
        .register(
            INLINE_TASK,
            RegisteredTask::Blocking {
                task: Arc::new(BlockingBodyThatRunsOn {
                    returned: Arc::clone(&returned),
                }),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task registers");
    let code = app_with(registry, BTreeMap::new());
    let _run = fx.start_parent(b"{}").await;
    let seen: Arc<Mutex<Option<(DurableStepOutcome, bool)>>> = Arc::new(Mutex::new(None));
    let at_the_end = Arc::clone(&seen);
    let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let (returned, at_the_end) = (Arc::clone(&returned), Arc::clone(&at_the_end));
        Box::pin(async move {
            let reply = ctx
                .dispatch_wire(ContextCall::RunInlineStep(InlineStepCall {
                    task_name: INLINE_TASK.to_owned(),
                    plain_input: b"{}".to_vec().into(),
                    config: InlineStepConfig {
                        attempt_timeout: Some(Duration::from_millis(50)),
                        ..InlineStepConfig::default()
                    },
                    end_hooks: Vec::new(),
                }))
                .await;
            let end = (answered_step(reply), returned.load(Ordering::SeqCst));
            *at_the_end.lock().expect("lock") = Some(end);
            Ok(DurableBodyResult::Completed(INLINE_OUTPUT.to_vec()))
        })
    };
    let _report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &body,
    )
    .await;
    let (outcome, body_returned) = seen
        .lock()
        .expect("lock")
        .take()
        .expect("the function got the end of its step");
    assert!(
        matches!(
            &outcome,
            DurableStepOutcome::Failed { error_code, .. }
                if error_code == perennial_core_model::catalog::BuiltInCode::TaskTimeout.as_str()
        ),
        "{outcome:?}"
    );
    assert!(body_returned, "the step ended while its blocking body ran");
}

fn answered_step(reply: ContextReply) -> DurableStepOutcome {
    let ContextReply::Answer(ContextAnswer::StepOutcome(outcome)) = reply else {
        panic!("the step call should answer its outcome, got {reply:?}");
    };
    outcome
}

pub(crate) async fn count_rows(fx: &DurableFixture, sql: &str) -> i64 {
    fx.db
        .client()
        .query_one(sql, &[])
        .await
        .expect("the count")
        .get(0)
}

/// A body that runs the inline step through the wire call, then a queued task
/// so that the wake-up suspends.
fn inline_then_echo(run: Uuid) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input = format!("{{\"run\":\"{run}\"}}").into_bytes();
            let reply = ctx
                .dispatch_wire(ContextCall::RunInlineStep(InlineStepCall {
                    task_name: INLINE_TASK.to_owned(),
                    plain_input: input.into(),
                    config: InlineStepConfig::default(),
                    end_hooks: Vec::new(),
                }))
                .await;
            let outcome = answered_step(reply);
            assert_eq!(
                outcome,
                DurableStepOutcome::Succeeded(INLINE_OUTPUT.to_vec())
            );
            let _echoed = ctx
                .run_step(super::DurableTaskRequest::new(
                    SENT_TASK,
                    b"\"after\"".to_vec(),
                ))
                .await?;
            Ok(DurableBodyResult::Completed(INLINE_OUTPUT.to_vec()))
        })
    }
}

/// An inline step through the wire call runs the body that the app code
/// registers, with an attempt fenced by the wake-up: its `send` commits, and a
/// command on its own workflow run is refused. The next wake-up replays the
/// step from the journal and does not run the body again.
#[tokio::test]
async fn an_inline_step_runs_the_registered_body_with_its_fenced_attempt_and_replays_once() {
    let fx = DurableFixture::new().await;
    let seen = Arc::new(InlineSeen::default());
    let code = app_with(inline_registry(&seen, fx.task_rc_id), BTreeMap::new());
    let run = fx.start_parent(b"{}").await;
    let body = inline_then_echo(run);

    let before = count_rows(&fx, "SELECT count(*) FROM perennial.perennial_task_runs").await;
    let first = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &body,
    )
    .await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(seen.runs.load(Ordering::SeqCst), 1);
    assert_eq!(*seen.send_committed.lock().expect("lock"), Some(true));
    assert_eq!(
        *seen.own_run_command.lock().expect("lock"),
        Some(RefusalKind::CommandOnOwnRun)
    );
    let after = count_rows(&fx, "SELECT count(*) FROM perennial.perennial_task_runs").await;
    // The inline step's own task run, the body's send and the queued step.
    assert_eq!(after - before, 3, "the send of the attempt committed");

    // Two tasks are queued: the one that the body of the inline step sent, and
    // the step of the durable body. The wake-up waits for the second.
    fx.complete_one_queued_task(b"\"echoed\"").await;
    fx.complete_one_queued_task(b"\"echoed\"").await;
    let second = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &body,
    )
    .await;
    assert!(matches!(
        second.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(
        seen.runs.load(Ordering::SeqCst),
        1,
        "the replay runs no body"
    );
}

/// A task that the definitions list and the app code does not register
/// quarantines the run `WORKFLOW_CODE_RAISED`.
#[tokio::test]
async fn an_inline_step_with_no_registered_body_quarantines_the_run() {
    let fx = DurableFixture::new().await;
    let code = app_with(TaskRegistry::new(), BTreeMap::new());
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            ctx.run_inline_step(InlineStepCall {
                task_name: INLINE_TASK.to_owned(),
                plain_input: b"{}".to_vec().into(),
                config: InlineStepConfig::default(),
                end_hooks: Vec::new(),
            })
            .await?;
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    };
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &body,
    )
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
        "{:?}",
        report.outcome
    );
    let (_state, reason) = fx.read_run_state_and_quarantine(run).await;
    assert_eq!(
        reason,
        Some(QuarantineReason::WorkflowCodeRaised.to_db_code())
    );
}

/// An inline step body whose output passed the bound of its blocks.
struct OutputAboveTheBound;

impl AsyncTaskFn for OutputAboveTheBound {
    fn execute(&self, _args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let refused = ResultBlocks::with_bound(4)
            .append(b"12345")
            .expect_err("the output is above the bound of its blocks");
        Box::pin(std::future::ready(RawTaskResult::OverBound(refused)))
    }
}

/// A result above the bound of a result value is recorded with the code of a
/// queued attempt, and its data names the task of the step.
#[tokio::test]
async fn an_inline_step_with_a_result_above_the_bound_is_recorded_with_the_serialization_code() {
    let fx = DurableFixture::new().await;
    let mut tasks = TaskRegistry::new();
    tasks
        .register(
            INLINE_TASK,
            RegisteredTask::Async {
                task: Arc::new(OutputAboveTheBound),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task registers");
    let code = app_with(tasks, BTreeMap::new());
    let _run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let outcome = ctx
                .run_inline_step(InlineStepCall {
                    task_name: INLINE_TASK.to_owned(),
                    plain_input: b"{}".to_vec().into(),
                    config: InlineStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            let DurableStepOutcome::Failed {
                error_code,
                error_data,
                ..
            } = outcome
            else {
                panic!("the step fails: {outcome:?}")
            };
            assert_eq!(error_code, "RESULT_TOO_LARGE");
            let data: serde_json::Value =
                serde_json::from_slice(&error_data.expect("the error names the bound"))
                    .expect("the data is JSON");
            assert_eq!(data["task_name"], INLINE_TASK);
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    };
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &body,
    )
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
}

/// What a hosted database step body does with its transaction, in a host that
/// the test plays: it learns the handle and its statements, and it sends them
/// through the wire like a bridge does.
#[derive(Default)]
struct HostScript {
    handle: Mutex<Option<DurableContextHandle>>,
    answers: Mutex<Vec<StepStatementOutcome>>,
    attempts: AtomicUsize,
}

struct HostedWriteStep {
    script: Arc<HostScript>,
    statements: Vec<Vec<StepStatement>>,
    declare_after: bool,
}

impl DatabaseStepBody for HostedWriteStep {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        _plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let script = Arc::clone(&self.script);
        let statements: Vec<StepStatement> = self.statements.concat();
        let declare_after = self.declare_after;
        Box::pin(async move {
            script.attempts.fetch_add(1, Ordering::SeqCst);
            let StepConnectionOpened::Connected(connection) = StepConnection::open(tx) else {
                panic!("the body runs as a hosted database step");
            };
            let token = connection.token();
            let handle = script
                .handle
                .lock()
                .expect("lock")
                .clone()
                .expect("the host has the handle");
            let host = async {
                for statement in statements {
                    let answer = handle.step_statement(token, statement).await;
                    script.answers.lock().expect("lock").push(answer);
                }
                // A statement after the step's end would find no open step;
                // here the token is still open.
                Ok::<(), ()>(())
            };
            connection.serve_while(host).await.expect("the host runs");
            match declare_after {
                true => Err(DatabaseStepBodyError::Declared {
                    error_code: "APP_DECLARED_ERR".to_owned(),
                    error_message: Some("the host body declared a failure".to_owned()),
                    error_data: None,
                }),
                false => Ok(b"{\"ok\":1}".to_vec()),
            }
        })
    }
}

fn statement(sql: &str, params: Vec<StepParam>) -> StepStatement {
    StepStatement {
        sql: sql.to_owned(),
        params,
    }
}

fn database_body(script: &Arc<HostScript>) -> impl DurableBody {
    let script = Arc::clone(script);
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let script = Arc::clone(&script);
        Box::pin(async move {
            *script.handle.lock().expect("lock") = Some(ctx.clone());
            let reply = ctx
                .dispatch_wire(ContextCall::RunDatabaseStep(DatabaseStepCall {
                    task_name: DATABASE_TASK.to_owned(),
                    plain_input: b"{}".to_vec().into(),
                    config: DatabaseStepConfig::default(),
                    end_hooks: Vec::new(),
                }))
                .await;
            match answered_step(reply) {
                DurableStepOutcome::Succeeded(output) => Ok(DurableBodyResult::Completed(output)),
                DurableStepOutcome::Failed { error_code, .. } => Ok(DurableBodyResult::Failed {
                    error_code,
                    error_message: None,
                    error_data: None,
                }),
                ended @ (DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. }) => {
                    panic!("the database step ended as {ended:?}")
                }
            }
        })
    }
}

fn database_app(
    script: &Arc<HostScript>,
    statements: Vec<StepStatement>,
    declare: bool,
) -> Arc<AppCode> {
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    steps.insert(
        RegisteredName::new(DATABASE_TASK.to_owned()).expect("a name"),
        Arc::new(HostedWriteStep {
            script: Arc::clone(script),
            statements: vec![statements],
            declare_after: declare,
        }),
    );
    app_with(TaskRegistry::new(), steps)
}

/// A database step through the wire call runs the registered body on the
/// transaction of the step; the statements of the host reach that transaction
/// by `StepStatement` and answer their rows, a transaction control statement
/// is refused, and a token that names no open step is refused.
#[tokio::test]
async fn a_database_step_runs_its_registered_body_and_serves_the_statements_of_the_host() {
    let fx = DurableFixture::new().await;
    let script = Arc::new(HostScript::default());
    let code = database_app(
        &script,
        vec![
            statement(
                "SELECT $1::bigint + 1 AS n, $2::text AS t, $3::boolean AS b, $4::text AS nothing",
                vec![
                    StepParam::Int64(41),
                    StepParam::Text("x".to_owned()),
                    StepParam::Bool(true),
                    StepParam::Null,
                ],
            ),
            statement("COMMIT", vec![]),
        ],
        false,
    );
    let run = fx.start_parent(b"{}").await;
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &database_body(&script),
    )
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let answers = script.answers.lock().expect("lock").clone();
    assert_eq!(
        answers,
        vec![
            StepStatementOutcome::Rows {
                rows: vec![StepRow {
                    values: vec![
                        StepValue::Int64(42),
                        StepValue::Text("x".to_owned()),
                        StepValue::Bool(true),
                        StepValue::Null,
                    ],
                }],
                count: CommandCount::Rows(1),
            },
            StepStatementOutcome::Refused(StepStatementRefusal::TransactionControl {
                word: "COMMIT"
            }),
        ]
    );
    let journal = fx.read_run_state_and_quarantine(run).await;
    assert_eq!(journal.1, None, "the run is not quarantined");

    // The step is closed: its token names no open step.
    let handle = script.handle.lock().expect("lock").clone().expect("handle");
    let stale = handle
        .step_statement(StepTxToken::new(1), statement("SELECT 1", vec![]))
        .await;
    assert_eq!(
        stale,
        StepStatementOutcome::Refused(StepStatementRefusal::NoOpenStep)
    );
}

/// A statement of the host answers the count of its command beside its rows:
/// a write that answers no row still counts the rows that it wrote, and a
/// command that has no count says so.
#[tokio::test]
async fn a_statement_of_the_host_answers_the_count_of_its_command() {
    let cases: [(&str, usize, CommandCount); 7] = [
        (
            "CREATE TEMPORARY TABLE host_orders (n bigint) ON COMMIT DROP",
            0,
            CommandCount::NoCount,
        ),
        (
            "INSERT INTO host_orders SELECT generate_series(1, 3)",
            0,
            CommandCount::Rows(3),
        ),
        (
            "INSERT INTO host_orders VALUES (4), (5) RETURNING n",
            2,
            CommandCount::Rows(2),
        ),
        (
            "UPDATE host_orders SET n = n + 10 WHERE n <= 3",
            0,
            CommandCount::Rows(3),
        ),
        (
            "/* no such order */ UPDATE host_orders SET n = 0 WHERE n = 99",
            0,
            CommandCount::Rows(0),
        ),
        ("SELECT n FROM host_orders", 5, CommandCount::Rows(5)),
        (
            "SELECT n FROM host_orders WHERE n = 99",
            0,
            CommandCount::Rows(0),
        ),
    ];
    let fx = DurableFixture::new().await;
    let script = Arc::new(HostScript::default());
    let statements = cases
        .iter()
        .map(|(sql, _, _)| statement(sql, vec![]))
        .collect();
    let code = database_app(&script, statements, false);
    let _run = fx.start_parent(b"{}").await;
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &database_body(&script),
    )
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let answers = script.answers.lock().expect("lock").clone();
    assert_eq!(answers.len(), cases.len());
    for ((sql, rows_answered, expected), answer) in cases.iter().zip(&answers) {
        let StepStatementOutcome::Rows { rows, count } = answer else {
            panic!("{sql} should run, got {answer:?}");
        };
        assert_eq!((rows.len(), count), (*rows_answered, expected), "{sql}");
    }
}

/// The value of the parameter of each statement of [`EachWayToRunAStatement`].
const PARAMETER_VALUE: &str = "a value of the app";

/// A body that runs one statement in each way that a body has.
struct EachWayToRunAStatement;

impl DatabaseStepBody for EachWayToRunAStatement {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        _input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        Box::pin(async move {
            let types = [ParameterType::Text];
            let values: [&dyn SizedValue; 1] = [&PARAMETER_VALUE];
            tx.execute_sql("first", "SELECT $1 AS way_1", &types, &values)
                .await?;
            let _count = tx
                .execute_count_sql("second", "SELECT $1 AS way_2", &types, &values)
                .await?;
            let _answer = tx
                .query_sql("third", "SELECT $1 AS way_3", &types, &values)
                .await?;
            let of_a_host = statement(
                "SELECT $1 AS way_4",
                vec![StepParam::Text(PARAMETER_VALUE.to_owned())],
            );
            let answer = run_step_statement(&mut tx, &of_a_host).await;
            assert!(
                matches!(answer, StepStatementOutcome::Rows { .. }),
                "{answer:?}"
            );
            Ok(b"{}".to_vec())
        })
    }
}

/// With the statement log on, each statement of a database step has one
/// record: its name and its SQL text, and no value of a parameter. A Rust body
/// runs `execute_count_sql` and `query_sql`; a statement of a Python or a
/// TypeScript body runs as `run_step_statement`.
#[tokio::test]
async fn each_statement_of_a_database_step_has_one_record_in_the_statement_log() {
    let fx = DurableFixture::new().await;
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    steps.insert(
        RegisteredName::new(DATABASE_TASK.to_owned()).expect("a name"),
        Arc::new(EachWayToRunAStatement),
    );
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let report = {
        let _capturing = capture.set_default();
        run_hosted_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Info,
            &begun,
            &DurableRunOptions::for_test_url(fx.db.url()),
            HostedCode::of_test(app_with(TaskRegistry::new(), steps)),
            &database_body(&Arc::new(HostScript::default())),
        )
        .await
        .expect("the wake-up runs")
    };
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let events = capture.events();
    let records: Vec<(Option<&str>, &str)> = events
        .iter()
        .filter(|event| event.target == "perennial.sql" && event.message.contains(" AS way_"))
        .map(|event| (event.field("statement"), event.message.as_str()))
        .collect();
    assert_eq!(
        records,
        vec![
            (Some("first"), "SELECT $1 AS way_1"),
            (Some("second"), "SELECT $1 AS way_2"),
            (Some("third"), "SELECT $1 AS way_3"),
            (Some("host_database_step_statement"), "SELECT $1 AS way_4"),
        ]
    );
    let with_the_value: Vec<&CapturedEvent> = events
        .iter()
        .filter(|event| format!("{event:?}").contains(PARAMETER_VALUE))
        .collect();
    assert!(with_the_value.is_empty(), "{with_the_value:?}");
}

/// A statement that the server refuses answers its SQLSTATE; the body that
/// declares a failure afterwards ends the step as failed, and the host's
/// transaction rolls back to the savepoint of the step.
#[tokio::test]
async fn a_failed_statement_answers_its_sqlstate_and_a_declared_failure_ends_the_step() {
    let fx = DurableFixture::new().await;
    let script = Arc::new(HostScript::default());
    let code = database_app(&script, vec![statement("SELECT 1/0", vec![])], true);
    let _run = fx.start_parent(b"{}").await;
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &database_body(&script),
    )
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Failed { .. }),
        "{:?}",
        report.outcome
    );
    let answers = script.answers.lock().expect("lock").clone();
    let [StepStatementOutcome::Failed(StepStatementFailure::ServerRefused { sqlstate, .. })] =
        answers.as_slice()
    else {
        panic!("the statement should fail on the server, got {answers:?}");
    };
    assert_eq!(sqlstate, "22012");
    assert_eq!(script.attempts.load(Ordering::SeqCst), 1);
}

/// A `wait_all` over a member list: one step member and `early` early
/// signal members, which the handle's `wait_all` takes (v9 `wait_all_list`).
fn wait_all_list_body(early_signals: usize) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let handle = ctx
                .start_step(super::DurableTaskRequest::new(SENT_TASK, b"1".to_vec()))
                .await?;
            let early: Vec<SignalArrival> = (0..early_signals)
                .map(|n| SignalArrival::Declared {
                    name: "approval".to_owned(),
                    match_key: SignalMatchKey::Key(format!("key-{n}")),
                })
                .collect();
            let until = WaitUntil::Bound(GraphTimerTarget::AfterDuration {
                duration_micros: 3_600_000_000,
            });
            let _answer = ctx
                .wait_all(vec![WaitMember::Step(handle)], early, until)
                .await?;
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    }
}

/// A wait list of the most members (`WAIT_MEMBER_MAXIMUM`) opens its wait and
/// suspends; one member more is refused as an invalid call, and the body
/// raises the refusal, which quarantines the run.
#[tokio::test]
async fn a_wait_all_list_at_its_bound_suspends_and_one_member_over_it_is_refused() {
    use perennial_core_model::core::defaults::WAIT_MEMBER_MAXIMUM;

    let fx = DurableFixture::new().await;
    let code = app_with(TaskRegistry::new(), BTreeMap::new());
    let _run = fx.start_parent(b"{}").await;
    let at_bound = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &wait_all_list_body(WAIT_MEMBER_MAXIMUM - 1),
    )
    .await;
    assert!(
        matches!(at_bound.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        at_bound.outcome
    );

    let fx_over = DurableFixture::new().await;
    let run_over = fx_over.start_parent(b"{}").await;
    let over = run_with(
        &fx_over,
        &fx_over
            .claim_and_begin(fx_over.parent_route_id, fx_over.parent_vid)
            .await,
        &code,
        &wait_all_list_body(WAIT_MEMBER_MAXIMUM),
    )
    .await;
    assert!(
        matches!(over.outcome, DurableTurnOutcome::Quarantined { .. }),
        "{:?}",
        over.outcome
    );
    let (_state, reason) = fx_over.read_run_state_and_quarantine(run_over).await;
    assert_eq!(
        reason,
        Some(QuarantineReason::WorkflowCodeRaised.to_db_code())
    );
}

pub(crate) fn caller_send_request(
    task_name: &str,
    input: &str,
    retention_days: i16,
    database: perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire,
) -> perennial_core_operations::operations::wire::families::caller::InCaller<
    perennial_core_operations::operations::wire::families::sends::requests::SendTaskRequest,
> {
    use perennial_core_model::wire::scalars::{Int, SmallInt, UserJson};
    use perennial_core_operations::operations::wire::families::caller::InCaller;
    use perennial_core_operations::operations::wire::families::sends::requests::{
        SendTaskRequest, TaskItem, TaskTarget,
    };
    use perennial_core_operations::operations::wire::families::sends::values::{
        DueWire, RetentionWire,
    };

    InCaller {
        database,
        call: SendTaskRequest {
            task: TaskTarget {
                name: RegisteredName::new(task_name.to_owned()).expect("valid task name"),
            },
            trace: None,
            item: TaskItem {
                input: UserJson::new(input.to_owned()).expect("valid json"),
                priority: Some(Int::new(50).expect("valid priority")),
                queue: None,
                retention: Some(RetentionWire::Days(
                    SmallInt::new(retention_days).expect("valid days"),
                )),
                due: DueWire(perennial_core_store::history::enqueue::TaskSendDue::Immediate),
                deadline: None,
                key: None,
                run_limit: None,
                sent_at: None,
                run: None,
            },
        },
    }
}

fn caller_start_request(
    workflow_name: &str,
    input: &str,
    retention_days: i16,
) -> perennial_core_operations::operations::wire::families::caller::InCaller<
    perennial_core_operations::operations::wire::families::sends::requests::StartWorkflowRequest,
> {
    use perennial_core_model::wire::scalars::{SmallInt, UserJson};
    use perennial_core_operations::operations::wire::families::caller::InCaller;
    use perennial_core_operations::operations::wire::families::sends::requests::{
        StartWorkflowRequest, WorkflowItem, WorkflowTarget,
    };
    use perennial_core_operations::operations::wire::families::sends::values::{
        DueWire, RetentionWire, WorkflowDeadlineWire,
    };
    use perennial_core_store::workflow_engine::start::WorkflowStartDeadline;

    InCaller {
        database: perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
        call: StartWorkflowRequest {
            workflow: WorkflowTarget {
                name: RegisteredName::new(workflow_name.to_owned()).expect("valid workflow name"),
                version: perennial_core_model::wire::scalars::Int::new(1).expect("valid version"),
                form: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
            },
            trace: None,
            item: WorkflowItem {
                input: UserJson::new(input.to_owned()).expect("valid json"),
                priority: None,
                retention: Some(RetentionWire::Days(
                    SmallInt::new(retention_days).expect("valid days"),
                )),
                due: DueWire(perennial_core_store::history::enqueue::TaskSendDue::Immediate),
                deadline: WorkflowDeadlineWire(WorkflowStartDeadline::OfVersion),
                key: None,
                run_limit: None,
                started_at: None,
                run: None,
            },
        },
    }
}

fn caller_signal_request(
    target_run: Uuid,
    workflow_name: &str,
    signal_name: &str,
    payload: &str,
) -> perennial_core_operations::operations::wire::families::caller::InCaller<
    perennial_core_operations::operations::wire::families::sends::requests::SignalWorkflowRequest,
> {
    use perennial_core_model::refusal::WorkflowRunId;
    use perennial_core_model::wire::scalars::{Text, UserJson};
    use perennial_core_operations::operations::wire::families::caller::InCaller;
    use perennial_core_operations::operations::wire::families::sends::requests::{
        SignalWire, SignalWorkflowRequest,
    };

    InCaller {
        database: perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire::Engine,
        call: SignalWorkflowRequest {
            run: WorkflowRunId::new(target_run),
            workflow: Some(
                RegisteredName::new(workflow_name.to_owned()).expect("valid workflow name"),
            ),
            form: perennial_core_operations::operations::reads::ExpectedForm::DurableFunction,
            signal: SignalWire {
                name: Text(signal_name.to_owned()),
                payload: perennial_core_operations::operations::wire::families::sends::values::PayloadWire::new(
                    payload.to_owned(),
                )
                .expect("a user value"),
                match_key: perennial_core_operations::operations::wire::match_key::MatchKeyWire::NoKey {},
                dedup_key: None,
            },
            request: None,
        },
    }
}

fn caller_wire_call<
    O: perennial_core_operations::operations::wire::operation::WireCallerOperation,
>(
    request: &O::Request,
) -> perennial_core_operations::operations::wire::WireCall {
    use perennial_core_model::wire::write::{WireOut, WriteWire};

    let mut out = WireOut::new();
    let args = request.write(&mut out);
    let meta = serde_json::to_vec(&serde_json::json!({ "op": O::NAME, "args": args }))
        .expect("caller wire call encodes");
    perennial_core_operations::operations::wire::WireCall {
        meta,
        values: out.into_values(),
    }
}

fn db_step_run_body(input: Vec<u8>) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let input = input.clone();
        Box::pin(async move {
            let outcome = ctx
                .run_database_step(DatabaseStepCall {
                    task_name: DATABASE_TASK.to_owned(),
                    plain_input: input.into(),
                    config: DatabaseStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            Ok(match outcome {
                DurableStepOutcome::Succeeded(out) => DurableBodyResult::Completed(out),
                DurableStepOutcome::Failed {
                    error_code,
                    error_message,
                    error_data,
                    ..
                } => DurableBodyResult::Failed {
                    error_code,
                    error_message,
                    error_data,
                },
                DurableStepOutcome::Cancelled { .. } | DurableStepOutcome::KeptRunning { .. } => {
                    DurableBodyResult::Failed {
                        error_code: "STEP_ENDED".to_owned(),
                        error_message: None,
                        error_data: None,
                    }
                }
            })
        })
    }
}

struct TypedCallerDbStep {
    target_wf_run: Uuid,
}

impl DatabaseStepBody for TypedCallerDbStep {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        use perennial_core_operations::operations::caller::signals::SignalWorkflowInCaller;
        use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
        use perennial_core_operations::operations::caller::workflow_start::StartWorkflowInCaller;
        use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;

        let target_wf_run = self.target_wf_run;
        Box::pin(async move {
            let commit = input == b"true";
            let _sent = tx
                .run_caller::<SendTaskInCaller>(caller_send_request(
                    SENT_TASK,
                    "{\"from\":\"db_step\"}",
                    14,
                    CallerDatabaseWire::Engine,
                ))
                .await
                .expect("typed send inside database step succeeds");
            let _started = tx
                .run_caller::<StartWorkflowInCaller>(caller_start_request(
                    "dur.parent",
                    "{\"from\":\"db_step\"}",
                    14,
                ))
                .await
                .expect("typed start inside database step succeeds");
            let _signalled = tx
                .run_caller::<SignalWorkflowInCaller>(caller_signal_request(
                    target_wf_run,
                    "wf.parent",
                    "approval",
                    "{\"ok\":true}",
                ))
                .await
                .expect("typed signal inside database step succeeds");
            match commit {
                true => Ok(b"\"committed\"".to_vec()),
                false => Err(DatabaseStepBodyError::Declared {
                    error_code: "STEP_ROLLED_BACK".to_owned(),
                    error_message: Some("rollback".to_owned()),
                    error_data: None,
                }),
            }
        })
    }
}

/// Typed `DatabaseStepTx::run_caller` executes send, start, and signal inside
/// the step's transaction: all three commit when the step succeeds, and all
/// three roll back to the step savepoint when the step fails.
#[tokio::test]
async fn database_step_run_caller_commits_and_rolls_back_send_start_and_signal() {
    let fx = DurableFixture::new().await;
    let target_wf_run = fx.start_parent(b"{\"target\":1}").await;
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    steps.insert(
        RegisteredName::new(DATABASE_TASK.to_owned()).expect("valid name"),
        Arc::new(TypedCallerDbStep { target_wf_run }),
    );
    let code = app_with(TaskRegistry::new(), steps);
    let task_sql = "SELECT count(*) FROM perennial.perennial_task_runs WHERE origin = 7";
    let cmd_sql = "SELECT count(*) FROM perennial.perennial_caller_commands";
    let started_sql = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE origin = 5";
    let tasks_before = count_rows(&fx, task_sql).await;
    let cmds_before = count_rows(&fx, cmd_sql).await;
    let started_before = count_rows(&fx, started_sql).await;

    let _rollback_run = fx.start_parent(b"{\"case\":\"rollback\"}").await;
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &db_step_run_body(b"false".to_vec()),
    )
    .await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    assert_eq!(count_rows(&fx, task_sql).await, tasks_before);
    assert_eq!(count_rows(&fx, cmd_sql).await, cmds_before);
    assert_eq!(count_rows(&fx, started_sql).await, started_before);

    let _commit_run = fx.start_parent(b"{\"case\":\"commit\"}").await;
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &db_step_run_body(b"true".to_vec()),
    )
    .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(count_rows(&fx, task_sql).await, tasks_before + 1);
    assert_eq!(
        count_rows(&fx, started_sql).await,
        started_before + 1,
        "the start is written with the step"
    );
    assert_eq!(
        count_rows(&fx, cmd_sql).await,
        cmds_before + 1,
        "the signal is held"
    );
}

/// What makes the transaction of a database step able only to roll back
/// before its body goes on.
#[derive(Debug, Clone, Copy)]
enum StepAborted {
    /// The core refuses a typed call.
    TypedCallRefused,
    /// The core refuses a wire call.
    WireCallRefused,
    /// The client refuses a call itself and tells the core.
    CallRefusedByTheClient,
    /// The server refuses a statement of the body.
    StatementFailed,
}

const STEP_ABORTED: [StepAborted; 4] = [
    StepAborted::TypedCallRefused,
    StepAborted::WireCallRefused,
    StepAborted::CallRefusedByTheClient,
    StepAborted::StatementFailed,
];

/// What the body does after the refusal: it returns an output, or it raises a
/// declared error.
#[derive(Debug, Clone, Copy)]
enum AfterAbort {
    Returns,
    Declares,
}

/// A statement and a call of a body after its transaction can only roll back:
/// the text of the failed statement and the refusal of the call.
type SeenAfterAbort = Arc<Mutex<Option<(String, RefusalKind)>>>;

/// A body that writes a row, meets `aborted`, tries one more statement and one
/// more call, and then ends by `after`.
struct GoesOnAfterAbort {
    aborted: StepAborted,
    after: AfterAbort,
    seen: SeenAfterAbort,
}

const INSERT_LEDGER_ROW: &str = "INSERT INTO app_ledger (label) VALUES ('step')";

/// Makes the transaction of `tx` able only to roll back, by `aborted`.
async fn abort_step(tx: &mut DatabaseStepTx<'_, '_>, aborted: StepAborted) {
    use perennial_core_model::core::client_family::ClientFamily;
    use perennial_core_model::refusal::RefusalCode;
    use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
    use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
    use perennial_core_operations::operations::wire::{WireCall, WireReply};

    // A database step has one database: a call on an app database is refused.
    let refused = caller_send_request(
        SENT_TASK,
        "{}",
        14,
        CallerDatabaseWire::App("other".to_owned()),
    );
    match aborted {
        StepAborted::TypedCallRefused => {
            let refusal = tx
                .run_caller::<SendTaskInCaller>(refused)
                .await
                .expect_err("a separate app database is refused in a database step");
            assert_eq!(refusal.code(), RefusalCode::AppDatabaseNotInConfig);
        }
        StepAborted::WireCallRefused => {
            let call = caller_wire_call::<SendTaskInCaller>(&refused);
            let reply = tx.run_caller_wire(call, ClientFamily::Python).await;
            assert!(matches!(reply, WireReply::Refused { .. }), "{reply:?}");
        }
        StepAborted::CallRefusedByTheClient => {
            let call = WireCall {
                meta: b"{\"refused_by_client\":\"SEND\"}".to_vec(),
                values: Vec::new(),
            };
            let reply = tx.run_caller_wire(call, ClientFamily::TypeScript).await;
            assert_eq!(
                reply,
                WireReply::Answered {
                    meta: b"{\"answer\":{}}".to_vec(),
                    values: Vec::new(),
                }
            );
        }
        StepAborted::StatementFailed => {
            let failure = tx
                .execute_sql("division", "SELECT 1 / 0", &[], &[])
                .await
                .expect_err("the server refuses a division by zero");
            assert!(
                matches!(failure, StatementFailure::StatementRefused { .. }),
                "{failure}"
            );
        }
    }
}

impl DatabaseStepBody for GoesOnAfterAbort {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        _input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
        use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;

        let (aborted, after) = (self.aborted, self.after);
        let seen = Arc::clone(&self.seen);
        Box::pin(async move {
            tx.execute_sql("ledger", INSERT_LEDGER_ROW, &[], &[])
                .await?;
            abort_step(&mut tx, aborted).await;
            let statement = tx
                .execute_sql("ledger", INSERT_LEDGER_ROW, &[], &[])
                .await
                .expect_err("a later statement of the body fails");
            let call = tx
                .run_caller::<SendTaskInCaller>(caller_send_request(
                    SENT_TASK,
                    "{}",
                    14,
                    CallerDatabaseWire::Engine,
                ))
                .await
                .expect_err("a later call of the body is refused");
            *seen.lock().expect("lock") = Some((statement.to_string(), call.kind));
            match after {
                AfterAbort::Returns => Ok(b"\"went on\"".to_vec()),
                AfterAbort::Declares => Err(DatabaseStepBodyError::Declared {
                    error_code: "APP_DECLARED_ERR".to_owned(),
                    error_message: None,
                    error_data: None,
                }),
            }
        })
    }
}

/// A body whose call was refused, or whose statement failed, goes on: a later
/// statement and a later call fail with the cause, and nothing of the attempt
/// is stored, whether the body returns or raises its own error.
#[tokio::test]
async fn a_database_step_that_goes_on_after_a_refused_call_or_a_failed_statement_stores_nothing() {
    for aborted in STEP_ABORTED {
        for after in [AfterAbort::Returns, AfterAbort::Declares] {
            let fx = DurableFixture::new().await;
            fx.db
                .client()
                .batch_execute("CREATE TABLE app_ledger (label text NOT NULL)")
                .await
                .expect("the table of the app");
            let seen = SeenAfterAbort::default();
            let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
            steps.insert(
                RegisteredName::new(DATABASE_TASK.to_owned()).expect("valid name"),
                Arc::new(GoesOnAfterAbort {
                    aborted,
                    after,
                    seen: Arc::clone(&seen),
                }),
            );
            let code = app_with(TaskRegistry::new(), steps);
            let _run = fx.start_parent(b"{}").await;
            let ended = wake_up_result(
                &fx,
                &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
                &code,
                &db_step_run_body(b"{}".to_vec()),
            )
            .await;
            let case = format!("{aborted:?}, then {after:?}: {ended:?}");
            let (statement, call) = seen.lock().expect("lock").take().expect(&case);
            assert!(
                statement.contains("the transaction is aborted"),
                "{case}: {statement}"
            );
            assert_eq!(
                call,
                RefusalKind::CallerTransactionFailed {
                    cause: CallerStatementCause::TransactionAlreadyAborted
                },
                "{case}"
            );
            let sent = "SELECT count(*) FROM perennial.perennial_task_runs WHERE origin = 7";
            assert_eq!(count_rows(&fx, sent).await, 0, "{case}");
            let rows = "SELECT count(*) FROM app_ledger";
            assert_eq!(count_rows(&fx, rows).await, 0, "{case}");
            let Ok(report) = &ended else {
                panic!("{case}");
            };
            assert!(
                matches!(report.outcome, DurableTurnOutcome::Failed { .. }),
                "{case}"
            );
            let code = match after {
                AfterAbort::Declares => "APP_DECLARED_ERR",
                AfterAbort::Returns => "STEP_TRANSACTION_ABORTED",
            };
            let ends = format!(
                "SELECT count(*) FROM perennial.perennial_workflow_run_step_outcomes o \
                 JOIN perennial.perennial_error_codes c ON c.error_code_id = o.error_code_id \
                 WHERE c.code = '{code}'"
            );
            assert_eq!(count_rows(&fx, &ends).await, 1, "{case}");
        }
    }
}

/// A body that hides the error of a refused statement and returns an output.
struct HidesARefusedStatement;

impl DatabaseStepBody for HidesARefusedStatement {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        _input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        Box::pin(async move {
            let _hidden = tx
                .execute_sql("division", "SELECT 1 / 0", &[], &[])
                .await
                .expect_err("the server refuses a division by zero");
            Ok(b"\"went on\"".to_vec())
        })
    }
}

/// A body whose first run meets a conflict with another transaction and raises
/// an error that does not say so, as the body of a client does. The next run
/// returns.
#[derive(Default)]
struct MeetsAConflictOnce {
    runs: std::sync::atomic::AtomicUsize,
}

impl DatabaseStepBody for MeetsAConflictOnce {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        _input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let run = self.runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if run > 0 {
                return Ok(b"\"done\"".to_vec());
            }
            let conflict =
                "DO $$ BEGIN RAISE EXCEPTION 'a conflict' USING ERRCODE = '40P01'; END $$";
            let raised = tx
                .execute_sql("conflict", conflict, &[], &[])
                .await
                .expect_err("the server aborts the transaction");
            Err(DatabaseStepBodyError::Unhandled(raised.to_string()))
        })
    }
}

/// The body `body` as a host runs it: after a call that failed, the host waits
/// for the end of the wake-up and returns nothing.
fn as_a_host_runs_it(body: impl DurableBody + 'static) -> impl DurableBody {
    let body = Arc::new(body);
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let body = Arc::clone(&body);
        Box::pin(async move {
            match body.run(ctx).await {
                Ok(result) => Ok(result),
                Err(_failed_call) => std::future::pending().await,
            }
        })
    }
}

/// A deadlock in the body of a client reaches the core as an unhandled error.
/// The server aborted the transaction with the SQLSTATE class 40, so the step
/// uses no attempt, and the next wake-up runs it again.
#[tokio::test]
async fn a_conflict_in_the_body_of_a_client_uses_no_attempt() {
    let fx = DurableFixture::new().await;
    let body = Arc::new(MeetsAConflictOnce::default());
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    let name = RegisteredName::new(DATABASE_TASK.to_owned()).expect("valid name");
    steps.insert(name, Arc::clone(&body) as Arc<dyn DatabaseStepBody>);
    let code = app_with(TaskRegistry::new(), steps);
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let run_body = as_a_host_runs_it(db_step_run_body(b"{}".to_vec()));
    let lost = wake_up_result(&fx, &begun, &code, &run_body).await;
    assert!(
        matches!(&lost, Err(error) if error.is_retryable()),
        "{lost:?}"
    );
    let attempts = "SELECT (SELECT count(*) FROM perennial.perennial_task_run_ends) \
         + (SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts)";
    assert_eq!(count_rows(&fx, attempts).await, 0);

    // The same wake-up runs again: the claim of the test has no other holder.
    let again = wake_up_result(&fx, &begun, &code, &run_body).await;
    assert!(
        matches!(&again, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Completed { .. })),
        "{again:?}"
    );
    assert_eq!(count_rows(&fx, attempts).await, 1);
}

/// Nothing but the stored failure can name the cause of an error that the body
/// hid, so its message holds the SQLSTATE of the refused statement.
#[tokio::test]
async fn a_database_step_that_hides_a_refused_statement_ends_with_its_sqlstate_in_the_message() {
    let fx = DurableFixture::new().await;
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    steps.insert(
        RegisteredName::new(DATABASE_TASK.to_owned()).expect("valid name"),
        Arc::new(HidesARefusedStatement),
    );
    let code = app_with(TaskRegistry::new(), steps);
    let _run = fx.start_parent(b"{}").await;
    let ended = wake_up_result(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &db_step_run_body(b"{}".to_vec()),
    )
    .await;
    let named = "SELECT count(*) FROM perennial.perennial_workflow_run_step_outcomes \
         WHERE position('SQLSTATE 22012'::bytea IN envelope) > 0";
    assert_eq!(count_rows(&fx, named).await, 1, "{ended:?}");
}

struct WireCallerDbStep {
    target_wf_run: Uuid,
    stale_capture: Arc<Mutex<Option<StepTxToken>>>,
}

impl DatabaseStepBody for WireCallerDbStep {
    fn run<'a, 'tx>(&self, tx: DatabaseStepTx<'a, 'tx>, _input: Vec<u8>) -> DatabaseStepFuture<'a> {
        use crate::host::hosted_steps::StepCallerOutcome;
        use perennial_core_model::core::client_family::ClientFamily;
        use perennial_core_operations::operations::caller::signals::SignalWorkflowInCaller;
        use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
        use perennial_core_operations::operations::caller::workflow_start::StartWorkflowInCaller;
        use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
        use perennial_core_operations::operations::wire::WireReply;

        let target_wf_run = self.target_wf_run;
        let stale_capture = Arc::clone(&self.stale_capture);
        Box::pin(async move {
            let StepConnectionOpened::Connected(conn) = StepConnection::open(tx) else {
                panic!("hosted database step must open a StepConnection");
            };
            let handle = conn.handle();
            *stale_capture.lock().expect("lock") = Some(handle.token());
            conn.serve_while(async move {
                let send_call = caller_wire_call::<SendTaskInCaller>(&caller_send_request(
                    SENT_TASK,
                    "{\"wire\":true}",
                    14,
                    CallerDatabaseWire::Engine,
                ));
                let StepCallerOutcome::Reply(WireReply::Answered { .. }) = handle
                    .run_caller_wire(send_call, ClientFamily::Python)
                    .await
                else {
                    panic!("send wire call must answer inside database step");
                };
                let start_call = caller_wire_call::<StartWorkflowInCaller>(&caller_start_request(
                    "dur.parent",
                    "{\"wire\":true}",
                    14,
                ));
                let StepCallerOutcome::Reply(WireReply::Answered { .. }) = handle
                    .run_caller_wire(start_call, ClientFamily::TypeScript)
                    .await
                else {
                    panic!("start wire call must answer inside database step");
                };
                let signal_call =
                    caller_wire_call::<SignalWorkflowInCaller>(&caller_signal_request(
                        target_wf_run,
                        "wf.parent",
                        "approval",
                        "{\"wire\":true}",
                    ));
                let StepCallerOutcome::Reply(WireReply::Answered { .. }) = handle
                    .run_caller_wire(signal_call, ClientFamily::Rust)
                    .await
                else {
                    panic!("signal wire call must answer inside database step");
                };
                Ok(b"\"wire-ok\"".to_vec())
            })
            .await
        })
    }
}

fn wire_caller_durable_body(stale_check: Arc<Mutex<Option<StepTxToken>>>) -> impl DurableBody {
    use crate::host::hosted_steps::StepCallerOutcome;
    use perennial_core_model::core::client_family::ClientFamily;
    use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
    use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;

    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let stale_check = Arc::clone(&stale_check);
        Box::pin(async move {
            let outcome = ctx
                .run_database_step(DatabaseStepCall {
                    task_name: DATABASE_TASK.to_owned(),
                    plain_input: b"{}".to_vec().into(),
                    config: DatabaseStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            let token = stale_check
                .lock()
                .expect("lock")
                .expect("step captured its token");
            let after_end = ctx
                .run_step_caller_wire(
                    token,
                    caller_wire_call::<SendTaskInCaller>(&caller_send_request(
                        SENT_TASK,
                        "{}",
                        14,
                        CallerDatabaseWire::Engine,
                    )),
                    ClientFamily::Python,
                )
                .await;
            assert_eq!(after_end, StepCallerOutcome::NoOpenStep);
            match outcome {
                DurableStepOutcome::Succeeded(out) => Ok(DurableBodyResult::Completed(out)),
                other @ (DurableStepOutcome::Failed { .. }
                | DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. }) => {
                    panic!("expected succeeded step, got {other:?}")
                }
            }
        })
    }
}

/// Bridge path (`StepConnection::handle().run_caller_wire` and
/// `DurableContextHandle::run_step_caller_wire`) executes caller-wire calls
/// atomically inside the open database step transaction and refuses stale tokens.
#[tokio::test]
async fn step_connection_and_context_handle_run_caller_wire_atomically() {
    let fx = DurableFixture::new().await;
    let target_wf_run = fx.start_parent(b"{\"target\":2}").await;
    let stale_token = Arc::new(Mutex::new(None::<StepTxToken>));
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    steps.insert(
        RegisteredName::new(DATABASE_TASK.to_owned()).expect("valid name"),
        Arc::new(WireCallerDbStep {
            target_wf_run,
            stale_capture: Arc::clone(&stale_token),
        }),
    );
    let code = app_with(TaskRegistry::new(), steps);
    let _run = fx.start_parent(b"{\"wire_step\":true}").await;
    let task_sql = "SELECT count(*) FROM perennial.perennial_task_runs WHERE origin = 7";
    let cmd_sql = "SELECT count(*) FROM perennial.perennial_caller_commands";
    let started_sql = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE origin = 5";
    let tasks_before = count_rows(&fx, task_sql).await;
    let cmds_before = count_rows(&fx, cmd_sql).await;
    let started_before = count_rows(&fx, started_sql).await;
    let durable = wire_caller_durable_body(Arc::clone(&stale_token));
    let report = run_with(
        &fx,
        &fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await,
        &code,
        &durable,
    )
    .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert_eq!(count_rows(&fx, task_sql).await, tasks_before + 1);
    assert_eq!(
        count_rows(&fx, started_sql).await,
        started_before + 1,
        "the start is written with the step"
    );
    assert_eq!(
        count_rows(&fx, cmd_sql).await,
        cmds_before + 1,
        "the signal is held"
    );
}
