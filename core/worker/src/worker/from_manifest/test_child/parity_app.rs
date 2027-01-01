//! The app of the parity test of the test runtime: a test runtime runs its
//! bodies in the test process, and a live worker runs them in its child
//! processes.
//!
//! What a body does is in its input ([`Act`], [`Call`]), so a new program of the
//! test needs no new body. A task body writes a line to the log file of its input
//! when it starts. The test reads there that a body began, and how often it ran.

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
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::{register_test_durable, test_key};
use crate::worker::executor::child_host::CHILD_MODE_ARGUMENT;
use crate::worker::from_manifest::wake_up_seat_tests::{app_definitions, Workflow};
use perennial_core_durable::durable::{
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableSleepRequest,
    DurableStepOutcome, DurableTaskRequest, StepRetry,
};
use perennial_core_durable::host::running_body::run_work::{
    run_cancel_signal, run_cancel_state, run_task_attempt, spawn_in_run, RunCancelState,
};
use perennial_core_durable::host::{
    AppCodeParts, DatabaseStepBody, DatabaseStepCall, DatabaseStepConfig, DatabaseStepFuture,
    DatabaseStepTx, DurableBody, DurableBodyFuture, DurableContextHandle, GraphBlueprint,
    GraphBuildContext, GraphBuildUserError, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphJoinRule, GraphNodeSpec, GraphTaskNodeSpec, GraphTimerTarget, InlineStepCall,
    InlineStepConfig, SignalArrival, SignalMatchKey, WaitFirstAnswer, WaitMember, WaitUntil,
    WorkflowCode,
};
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::check_words::declared::{
    stored_step_options_text, DeclaredBackoff, DeclaredCancelGrace, DeclaredDefinitions,
    DeclaredErrorCode, DeclaredNumber, DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry,
};
use perennial_core_model::check_words::inputs::RetryCodeDeclaration;
use perennial_core_model::check_words::problem::DefinitionSite;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::{
    SignalDeclaration, SuspectedTasks, TaskDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget,
    WorkflowForm,
};
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{
    AttemptPlace, RawTaskResult, RegisteredTask, ResultBlocks, TaskError,
};
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::workflow_engine::args_merge::encode_plain_json_bytes;

/// The durable function that makes the calls of its input ([`CallsInput`]).
pub const CALLS_FLOW: &str = "parity.flows.calls";
/// The child workflow of the app, with the body of [`CALLS_FLOW`].
const LEAF_FLOW: &str = "parity.flows.leaf";
/// The graph of a first task, two tasks after it, a join of both, and
/// [`LEAF_FLOW`] after the join. Its input is the one of its first task
/// ([`TaskInput`]).
pub const JOIN_GRAPH: &str = "parity.graphs.join";
/// The database step task of the app.
const DATABASE_STEP: &str = "parity.steps.database";
/// The signal that [`Call::WaitForTheSignal`] waits for.
pub const SIGNAL: &str = "parity.go_on";

/// The code of [`Act::FailWithOwnCode`] and [`Call::FailWithOwnCode`]. No policy
/// retries it.
const OWN_CODE: &str = "PARITY_FAILED";
/// The code that the policy of each task retries.
const RETRIED_CODE: &str = "PARITY_AGAIN";

/// The output of a task body that returns.
const OUTPUT: &[u8] = br#"{"done":true}"#;
/// The text of each panic of the app.
const PANIC_TEXT: &str = "a body of the parity app breaks";
const ONE_SECOND: Duration = Duration::from_secs(1);
/// The longest time that a body holds its thread: past each limit that ends it.
const HOLD: Duration = Duration::from_secs(30);
/// The run time of the work that [`Act::LeaveWork`] leaves: inside the cancel
/// grace of its task.
const LEFT_WORK: Duration = Duration::from_millis(300);
/// The longest wait for the signal: no run of the test reaches it.
const SIGNAL_WAIT: Duration = Duration::from_secs(3_600);

/// The task of the queued steps and of the graph.
const QUEUED_STEP: QueuedTask = QueuedTask::on(ExecutionMode::Isolated);
/// The task of the inline steps: its mode is the one of the wake-ups.
const INLINE_STEP: QueuedTask = QueuedTask::on(ExecutionMode::SharedAsync);

/// The timeout of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeLimit {
    /// For a body that runs over it.
    OneSecond,
    /// For a body that ends in another way.
    OneMinute,
}

/// A queued task of the app: the seat of its body, and its timeout. Each one has
/// a cancel grace of one second where its seat takes one, and a retry after one
/// second for [`RETRIED_CODE`] and for a timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedTask {
    pub(crate) seat: ExecutionMode,
    pub limit: TimeLimit,
}

impl QueuedTask {
    const ALL: [Self; 6] = [
        Self::on(ExecutionMode::Isolated),
        Self::on(ExecutionMode::SharedAsync),
        Self::on(ExecutionMode::SharedThread),
        Self::for_a_second_on(ExecutionMode::Isolated),
        Self::for_a_second_on(ExecutionMode::SharedAsync),
        Self::for_a_second_on(ExecutionMode::SharedThread),
    ];

    pub const fn on(seat: ExecutionMode) -> Self {
        Self {
            seat,
            limit: TimeLimit::OneMinute,
        }
    }

    pub const fn for_a_second_on(seat: ExecutionMode) -> Self {
        Self {
            seat,
            limit: TimeLimit::OneSecond,
        }
    }

    pub const fn name(self) -> &'static str {
        match (self.seat, self.limit) {
            (ExecutionMode::Isolated, TimeLimit::OneMinute) => "parity.isolated",
            (ExecutionMode::SharedAsync, TimeLimit::OneMinute) => "parity.shared_async",
            (ExecutionMode::SharedThread, TimeLimit::OneMinute) => "parity.shared_thread",
            (ExecutionMode::Isolated, TimeLimit::OneSecond) => "parity.isolated.one_second",
            (ExecutionMode::SharedAsync, TimeLimit::OneSecond) => "parity.shared_async.one_second",
            (ExecutionMode::SharedThread, TimeLimit::OneSecond) => {
                "parity.shared_thread.one_second"
            }
        }
    }

    fn timeout(self) -> DeclaredNumber {
        DeclaredNumber::microseconds_of(match self.limit {
            TimeLimit::OneSecond => ONE_SECOND,
            TimeLimit::OneMinute => Duration::from_secs(60),
        })
    }
}

/// What the body of a task does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Act {
    Return,
    /// Fails with a code that no policy retries.
    FailWithOwnCode,
    Panic,
    /// Fails in its first attempt with a code that the policy retries.
    FailOnce,
    /// Waits for its stop request, then returns.
    WaitForItsStop,
    /// Waits for it in its first attempt, and returns at once in the next one.
    WaitForItsStopOnce,
    /// Holds its thread, whatever stops it.
    HoldItsThread,
    /// Returns while work that it started runs on, and the work ends soon.
    LeaveWork,
    /// Returns while work that it started runs on without an end.
    LeaveEndlessWork,
    /// Writes to the log where it runs, then returns.
    TellItsPlace,
    /// Ends the child process of a worker. In the test process it returns.
    KillItsProcess,
}

/// The input of a task body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TaskInput {
    act: Act,
    log: PathBuf,
}

/// The input of a task body that does `act` and writes its line to `log`.
pub fn task_input(act: Act, log: &Path) -> Vec<u8> {
    let input = TaskInput {
        act,
        log: log.to_owned(),
    };
    serde_json::to_vec(&input).expect("an input of the app is JSON")
}

/// One call of [`CALLS_FLOW`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Call {
    QueuedStep(Act),
    InlineStep(Act),
    DatabaseStep,
    /// Runs a child workflow.
    Child,
    /// Sleeps for one second.
    Sleep,
    WaitForTheSignal,
    Panic,
    /// Ends the run failed with a declared code.
    FailWithOwnCode,
    /// Ends the child process of a worker. In the test process it does nothing.
    KillItsProcess,
}

/// The input of [`CALLS_FLOW`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CallsInput {
    calls: Vec<Call>,
    /// The log file of the task bodies that the calls run.
    log: PathBuf,
}

/// The input of a run of [`CALLS_FLOW`] that makes `calls`.
pub fn calls_input(calls: &[Call], log: &Path) -> Vec<u8> {
    let input = CallsInput {
        calls: calls.to_vec(),
        log: log.to_owned(),
    };
    serde_json::to_vec(&input).expect("an input of the app is JSON")
}

/// The input `plain` of a body of the app.
///
/// # Panics
///
/// When it is not of the type: a defect of the test.
fn read_input<T: DeserializeOwned>(plain: &[u8]) -> T {
    match serde_json::from_slice(plain) {
        Ok(input) => input,
        Err(error) => panic!(
            "an input of the parity app does not read ({error}): {}",
            String::from_utf8_lossy(plain)
        ),
    }
}

/// Appends `line` to the log file `log`, in one write.
fn note(log: &Path, line: &str) {
    let written = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
        .and_then(|mut file| file.write_all(format!("{line}\n").as_bytes()));
    if let Err(error) = written {
        panic!("write to {}: {error}", log.display());
    }
}

/// The retry policy of each task of the app.
fn retry() -> DeclaredTaskRetry {
    DeclaredTaskRetry::RetryOn {
        codes: vec![
            RetryCodeDeclaration::Declared(RETRIED_CODE.to_owned()),
            RetryCodeDeclaration::BuiltIn(BuiltInCode::TaskTimeout),
        ],
        max_attempts: 2.into(),
        jitter_percent: 0.into(),
        backoff: DeclaredBackoff::Fixed {
            intervals_micros: vec![DeclaredNumber::microseconds_of(ONE_SECOND)],
        },
    }
}

/// The definitions of the app, as a client declares them.
pub fn definitions() -> DeclaredDefinitions {
    let tasks: Vec<(&str, ExecutionMode)> = QueuedTask::ALL
        .iter()
        .map(|task| (task.name(), task.seat))
        .collect();
    let mut app = app_definitions(&tasks, workflows());
    app.error_codes = vec![OWN_CODE.to_owned(), RETRIED_CODE.to_owned()];
    // The cases test the limits of a shared seat. A case that ends its child would send
    // the next run of the same task alone, to an isolated child with other limits.
    app.cluster_settings.suspected_tasks = SuspectedTasks::KeepShared;
    app.tasks.push(TaskDeclaration {
        name: DATABASE_STEP.to_owned(),
        placement: TaskPlacement::DatabaseStep,
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: Vec::new(),
    });
    for workflow in &mut app.workflows {
        if workflow.name == CALLS_FLOW {
            workflow.signals = vec![SignalDeclaration {
                name: SIGNAL.to_owned(),
                buffer_limit: 1,
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            }];
        }
    }
    for version in &mut app.workflow_versions {
        if version.workflow_name == CALLS_FLOW {
            version.signals = vec![SIGNAL.to_owned()];
        }
    }
    let mut declared = DeclaredDefinitions::widened_for_test(&app);
    for task in QueuedTask::ALL {
        for definition in &mut declared.tasks {
            if definition.name == task.name() {
                declare_limits(definition, task);
            }
        }
    }
    declared
}

/// The workflows of the app. Their wake-ups run on shared async seats.
fn workflows() -> Vec<Workflow> {
    let queued = WaitTarget::Task(QUEUED_STEP.name().to_owned());
    let leaf = WaitTarget::Workflow(LEAF_FLOW.to_owned());
    let workflow = |name, form, steps| Workflow {
        name,
        form,
        mode: ExecutionMode::SharedAsync,
        steps,
    };
    vec![
        workflow(
            CALLS_FLOW,
            WorkflowForm::DurableFunction,
            vec![
                queued.clone(),
                WaitTarget::Task(INLINE_STEP.name().to_owned()),
                WaitTarget::Task(DATABASE_STEP.to_owned()),
                leaf.clone(),
            ],
        ),
        workflow(LEAF_FLOW, WorkflowForm::DurableFunction, Vec::new()),
        workflow(JOIN_GRAPH, WorkflowForm::Graph, vec![queued, leaf]),
    ]
}

/// Gives `definition`, the definition of `task`, its timeout, its cancel grace,
/// its retry policy and its codes. A thread seat takes no cancel grace.
fn declare_limits(definition: &mut DeclaredTask, task: QueuedTask) {
    let DeclaredTaskPlacement::Queued { cancel_grace, .. } = &mut definition.placement else {
        panic!("the task {} is a queued task", task.name());
    };
    *cancel_grace = match task.seat {
        ExecutionMode::Isolated | ExecutionMode::SharedAsync => {
            DeclaredCancelGrace::Microseconds(DeclaredNumber::microseconds_of(ONE_SECOND))
        }
        ExecutionMode::SharedThread => DeclaredCancelGrace::NotSet,
    };
    definition.timeout_micros = task.timeout();
    definition.retry = retry();
    definition.declared_error_codes = [OWN_CODE, RETRIED_CODE]
        .map(|code| DeclaredErrorCode {
            code: code.to_owned(),
            site: DefinitionSite::NotCaptured,
        })
        .to_vec();
}

/// The code of the app alone, for a test runtime.
pub fn code() -> AppCodeParts {
    let mut tasks = TaskRegistry::new();
    let mut database_steps = BTreeMap::new();
    let mut workflows = WorkflowCode::new();
    register(&mut tasks, &mut database_steps, &mut workflows);
    AppCodeParts {
        tasks,
        database_steps,
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    }
}

/// Registers the bodies of the app in the app of the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(
    tasks: &mut TaskRegistry,
    database_steps: &mut BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
    workflows: &mut WorkflowCode,
) {
    for task in QueuedTask::ALL {
        let metadata = TaskMetadata::default();
        let body = match task.seat {
            ExecutionMode::Isolated | ExecutionMode::SharedAsync => RegisteredTask::Async {
                task: Arc::new(AsyncAct),
                metadata,
            },
            ExecutionMode::SharedThread => RegisteredTask::Blocking {
                task: Arc::new(BlockingAct),
                metadata,
            },
        };
        tasks
            .register(task.name(), body)
            .expect("the task of the parity app registers");
    }
    let name = RegisteredName::new(DATABASE_STEP.to_owned()).expect("a short step name");
    let before = database_steps.insert(name, Arc::new(database_step));
    assert!(before.is_none(), "{DATABASE_STEP} is registered once");
    for flow in [CALLS_FLOW, LEAF_FLOW] {
        register_test_durable(workflows, flow, calls_flow());
    }
    workflows
        .register_graph(&test_key(JOIN_GRAPH), Arc::new(join_graph))
        .expect("the graph of the parity app registers");
}

/// The rest of a task body, after the line that it writes at its start.
enum Rest {
    Return,
    FailWith(&'static str),
    Panic,
    WaitForTheStop,
    HoldTheThread,
    LeaveWork,
    LeaveEndlessWork,
}

/// The start of a task body with the input `input`: it writes its line, and the
/// act and the number of the attempt give the rest.
fn begin(input: &TaskInput) -> Rest {
    let attempt = run_task_attempt().expect("a body runs in its attempt");
    let number = attempt.attempt().get();
    note(&input.log, &format!("{:?}, attempt {number}", input.act));
    match (input.act, number) {
        (Act::Return, _) | (Act::FailOnce | Act::WaitForItsStopOnce, 2..) => Rest::Return,
        (Act::FailWithOwnCode, _) => Rest::FailWith(OWN_CODE),
        (Act::Panic, _) => Rest::Panic,
        (Act::FailOnce, _) => Rest::FailWith(RETRIED_CODE),
        (Act::WaitForItsStop | Act::WaitForItsStopOnce, _) => Rest::WaitForTheStop,
        (Act::HoldItsThread, _) => Rest::HoldTheThread,
        (Act::LeaveWork, _) => Rest::LeaveWork,
        (Act::LeaveEndlessWork, _) => Rest::LeaveEndlessWork,
        (Act::TellItsPlace, _) => {
            note(
                &input.log,
                match attempt.place() {
                    AttemptPlace::Claimed(_) => "on the claim of a worker",
                    AttemptPlace::TestRun(_) => "in a test run",
                },
            );
            Rest::Return
        }
        (Act::KillItsProcess, _) => {
            kill_this_child_process();
            Rest::Return
        }
    }
}

fn returned() -> RawTaskResult {
    RawTaskResult::Ok(ResultBlocks::from_vec(OUTPUT.to_vec()))
}

fn failed(code: &str) -> RawTaskResult {
    let error = TaskError::custom(code, "the body fails as its input asks");
    RawTaskResult::Err(error.expect("a code of the app"))
}

/// Ends this process when it is the child process of a worker.
fn kill_this_child_process() {
    if std::env::args_os().any(|argument| argument == CHILD_MODE_ARGUMENT) {
        // SAFETY: `raise` takes a signal number and reads no memory of this process.
        let _ended_by_it = unsafe { libc::raise(libc::SIGKILL) };
    }
}

/// The body of the tasks on isolated and on shared async seats.
struct AsyncAct;

impl AsyncTaskFn for AsyncAct {
    fn execute(&self, args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input: TaskInput = read_input(&args);
        Box::pin(async move {
            match begin(&input) {
                Rest::Return => {}
                Rest::FailWith(code) => return failed(code),
                Rest::Panic => panic!("{PANIC_TEXT}"),
                Rest::WaitForTheStop => {
                    let signal = run_cancel_signal().expect("a body runs in a run");
                    signal.cancelled().await;
                }
                Rest::HoldTheThread => std::thread::sleep(HOLD),
                Rest::LeaveWork => leave(async move {
                    tokio::time::sleep(LEFT_WORK).await;
                    note(&input.log, "the left work ended");
                }),
                Rest::LeaveEndlessWork => leave(std::future::pending()),
            }
            returned()
        })
    }
}

/// Starts `work` in the run of the calling body.
fn leave(work: impl Future<Output = ()> + Send + 'static) {
    let _it_runs_on = spawn_in_run("left", work).expect("the run takes work");
}

/// The body of the tasks on thread seats.
struct BlockingAct;

impl BlockingTaskFn for BlockingAct {
    fn execute(&self, args: Vec<u8>) -> RawTaskResult {
        let input: TaskInput = read_input(&args);
        match begin(&input) {
            Rest::Return => {}
            Rest::FailWith(code) => return failed(code),
            Rest::Panic => panic!("{PANIC_TEXT}"),
            Rest::WaitForTheStop => {
                let give_up = Instant::now() + HOLD;
                while run_cancel_state() == RunCancelState::NotRequested && Instant::now() < give_up
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            Rest::HoldTheThread => std::thread::sleep(HOLD),
            Rest::LeaveWork | Rest::LeaveEndlessWork => {
                panic!("the thread of a blocking body takes no work of its run")
            }
        }
        returned()
    }
}

/// The body of [`DATABASE_STEP`]: it writes its line and returns.
fn database_step<'a, 'tx>(_tx: DatabaseStepTx<'a, 'tx>, plain: Vec<u8>) -> DatabaseStepFuture<'a> {
    Box::pin(async move {
        let input: TaskInput = read_input(&plain);
        note(&input.log, "a database step");
        Ok(OUTPUT.to_vec())
    })
}

/// What a call of [`CALLS_FLOW`] gave.
enum Made {
    /// The run goes on. The text is what the function saw.
    Seen(String),
    EndsTheRun(DurableBodyResult),
}

/// The durable function of the app: it makes the calls of its input, one after
/// the other, and returns what it saw of each one.
fn calls_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input: CallsInput = read_input(&ctx.facts().input);
            let mut seen = Vec::new();
            for call in input.calls {
                match make(&ctx, call, &input.log).await? {
                    Made::Seen(text) => seen.push(text),
                    Made::EndsTheRun(result) => return Ok(result),
                }
            }
            let output = serde_json::to_vec(&seen).expect("a list of texts is JSON");
            Ok(DurableBodyResult::Completed(output))
        })
    })
}

/// Makes the call `call` on `ctx`. A task body that it runs writes to `log`.
async fn make(
    ctx: &DurableContextHandle,
    call: Call,
    log: &Path,
) -> Result<Made, DurableBodyError> {
    let outcome = match call {
        Call::QueuedStep(act) => {
            let request = DurableTaskRequest::new(QUEUED_STEP.name(), task_input(act, log));
            ctx.run_step(request).await?
        }
        Call::InlineStep(act) => ctx.run_inline_step(inline_step(act, log)).await?,
        Call::DatabaseStep => {
            let step = DatabaseStepCall {
                task_name: DATABASE_STEP.to_owned(),
                plain_input: task_input(Act::Return, log).into(),
                config: DatabaseStepConfig::default(),
                end_hooks: Vec::new(),
            };
            ctx.run_database_step(step).await?
        }
        Call::Child => {
            let request = DurableChildRequest::new(LEAF_FLOW, calls_input(&[], log));
            ctx.run_child(request).await?
        }
        Call::Sleep => {
            ctx.sleep(DurableSleepRequest::after(ONE_SECOND)).await?;
            return Ok(Made::Seen("slept".to_owned()));
        }
        Call::WaitForTheSignal => return wait_for_the_signal(ctx).await.map(Made::Seen),
        Call::Panic => panic!("{PANIC_TEXT}"),
        Call::FailWithOwnCode => {
            return Ok(Made::EndsTheRun(DurableBodyResult::Failed {
                error_code: OWN_CODE.to_owned(),
                error_message: None,
                error_data: None,
            }))
        }
        Call::KillItsProcess => {
            kill_this_child_process();
            return Ok(Made::Seen("no child process".to_owned()));
        }
    };
    Ok(Made::Seen(text_of(&outcome)))
}

/// The inline step of [`INLINE_STEP`] that does `act`, with the retry policy that
/// the task declares.
fn inline_step(act: Act, log: &Path) -> InlineStepCall {
    let options = stored_step_options_text(&retry(), Some(&INLINE_STEP.timeout()))
        .expect("the retry policy of the app has a stored text");
    InlineStepCall {
        task_name: INLINE_STEP.name().to_owned(),
        plain_input: task_input(act, log).into(),
        config: InlineStepConfig {
            retry: StepRetry::from_stored_options(options.as_bytes()),
            ..InlineStepConfig::default()
        },
        end_hooks: Vec::new(),
    }
}

/// What the function saw of a step that ended with `outcome`. Pure.
fn text_of(outcome: &DurableStepOutcome) -> String {
    match outcome {
        DurableStepOutcome::Succeeded(_) => "succeeded".to_owned(),
        DurableStepOutcome::Failed { error_code, .. } => format!("failed with {error_code}"),
        DurableStepOutcome::Cancelled { .. } => "cancelled".to_owned(),
        DurableStepOutcome::KeptRunning { .. } => "kept_running".to_owned(),
    }
}

async fn wait_for_the_signal(ctx: &DurableContextHandle) -> Result<String, DurableBodyError> {
    let signal = WaitMember::Signal(SignalArrival::Declared {
        name: SIGNAL.to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    let until = WaitUntil::Bound(GraphTimerTarget::after_duration(SIGNAL_WAIT));
    match ctx.wait_first(vec![signal], until).await? {
        WaitFirstAnswer::SignalReceived { signal, .. } => Ok(format!(
            "the signal {}",
            String::from_utf8_lossy(&signal.payload)
        )),
        other @ (WaitFirstAnswer::StepEnded { .. }
        | WaitFirstAnswer::EndRequested { .. }
        | WaitFirstAnswer::Changed { .. }
        | WaitFirstAnswer::TimeReached { .. }) => {
            panic!("the wait ended without the signal: {other:?}")
        }
    }
}

/// The builder of [`JOIN_GRAPH`].
fn join_graph(ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    let Some(plain) = &ctx.plain_input else {
        panic!("the input of the graph of the parity app is plain");
    };
    let first: TaskInput = read_input(plain);
    let task = |seq: i32, id: &str, act: Act, after: Vec<GraphEdge>| {
        let mut node = GraphTaskNodeSpec::new(QUEUED_STEP.name());
        node.static_input = Some(static_input(&task_input(act, &first.log)));
        GraphNodeSpec::task(seq, id, node, after)
    };
    let mut leaf = GraphChildNodeSpec::new(LEAF_FLOW);
    leaf.static_input = Some(static_input(&calls_input(&[], &first.log)));
    Ok(GraphBlueprint {
        nodes: vec![
            task(1, "first", first.act, vec![]),
            task(2, "left", Act::Return, vec![GraphEdge::succeeded(1)]),
            task(3, "right", Act::Return, vec![GraphEdge::succeeded(1)]),
            GraphNodeSpec::join(
                4,
                "both",
                GraphJoinRule::AllOf,
                vec![GraphEdge::succeeded(2), GraphEdge::succeeded(3)],
            ),
            GraphNodeSpec::child(5, "leaf", leaf, vec![GraphEdge::succeeded(4)]),
        ],
        end: GraphEndRule::all_of(Some(5), vec![GraphEdge::succeeded(5)]),
    })
}

/// The static input of a node with the plain JSON input `plain`. Pure.
fn static_input(plain: &[u8]) -> Vec<u8> {
    let text = std::str::from_utf8(plain).expect("an input of the app is JSON text");
    encode_plain_json_bytes(text)
}
