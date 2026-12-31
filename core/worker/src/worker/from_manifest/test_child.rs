//! The core test child: the running test binary started again in child mode,
//! as a Rust worker binary starts itself. Its app registers the task bodies,
//! the durable function bodies and the graph builder of the wake-up tests,
//! written in Rust, by name and version.
//!
//! Each crate whose tests start such a child has a child test of its own: a
//! test with the name [`CHILD_TEST_FUNCTION`], in any module, that calls
//! [`serve_as_core_test_child`]. The worker of a test runs
//! [`core_test_child_command`]: the test binary with the exact name of its
//! child test as its filter, then `--`, the directory where each child records
//! its pid, and the child mode argument, after which the spawner appends the
//! socket descriptor and the worker pid. The test harness takes every
//! argument after `--` as one more filter, which names no test. In a run of
//! the test suite, the test finds no child mode argument and ends at once.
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

use std::ffi::OsString;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::Value;

use crate::worker::executor::child_host::{
    child_mode, run_child_host, BodyScope, BodyScopeSource, ChildApp, ChildHostFacts,
    ChildLogSetup, ChildMode, EndedAttempt, EndedSpanMaker, EndedSpanScope, EventHandlerSet,
    EventLoopWatch, HandlerChildApp, HandlerError, HandlerSpanSource, HostCoreState, HostCoreStop,
    HostCoreWatch, LeaseEndLog, CHILD_MODE_ARGUMENT,
};
use perennial_core_durable::durable::{
    DurableBodyError, DurableBodyResult, DurableSleepRequest, DurableStepOutcome,
    DurableTaskRequest,
};
use perennial_core_durable::host::{
    AppCode, AppCodeParts, DurableBody, DurableBodyFuture, DurableContextHandle, WorkflowCode,
    WorkflowCodeKey,
};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::events::{encode_event, AnyEvent, FeedNotice};
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildUserError, GraphChildNodeSpec, GraphEdge,
    GraphEndRule, GraphJoinRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use std::collections::BTreeMap;

pub mod app_relay_bodies;
pub mod late_call_bodies;
pub(super) mod left_call_bodies;
pub(super) mod lingering_wait_bodies;
pub(super) mod loss_bodies;
pub mod parity_app;
pub mod relay_bodies;
pub(super) mod segment_bodies;
pub(super) mod step_bodies;
pub(super) mod timer_bodies;
pub(super) mod walk_bodies;

/// The function name of the child test of each test binary.
const CHILD_TEST_FUNCTION: &str = "the_core_test_child_serves_its_worker_in_child_mode";
/// The argument before the directory where each child records its pid.
const PID_DIRECTORY_ARGUMENT: &str = "--perennial-test-child-pids";

/// The task of the test app: it returns its input.
pub const ECHO_TASK: &str = "app.tasks.echo";
/// The durable function of the end-to-end test.
pub(super) const DURABLE_FLOW: &str = "app.flows.durable";
/// The durable function whose first wake-up ends its child process.
pub(super) const CRASH_ONCE_FLOW: &str = "app.flows.crash_once";
/// The body of [`CRASH_ONCE_FLOW`] under a name of its own, for the test
/// that holds the settle task of its crashed wake-up (`forget_hold`): no
/// other test arms or meets a hold of this name.
pub(super) const HELD_CRASH_ONCE_FLOW: &str = "app.flows.crash_once_held";
/// A durable function with a name of its own and no task step, for the test
/// that holds the settle task of its wake-up (`seat_notify_probe`): no other
/// run on its worker frees a seat while the hold waits.
pub(super) const SEAT_NOTIFY_FLOW: &str = "app.flows.seat_notify";
/// The input of the task step of [`DURABLE_FLOW`].
pub(super) const STEP_INPUT: &[u8] = br#"{"n":1}"#;
/// The sleep of [`DURABLE_FLOW`] between its task step and its record.
pub(super) const FLOW_SLEEP: Duration = Duration::from_secs(1);
/// The output of the durable functions.
pub(super) const FLOW_OUTPUT: &[u8] = br#"{"done":true}"#;
/// The task that pauses for the microseconds that its input names
/// (`{"micros": n}`), then returns its input. With a file name
/// (`{"micros": n, "until_file": "<path>"}`) the pause also ends when that
/// file exists.
pub(super) const PAUSE_TASK: &str = "app.tasks.pause";
/// The task that ends its child process while the file that its input
/// names exists (`{"micros": n, "abort_flag": "<path>"}`): it removes the file,
/// pauses, and aborts; with no file it returns its input.
pub(super) const ABORT_ONCE_TASK: &str = "app.tasks.abort_once";
/// The durable function that starts a [`PAUSE_TASK`] step with its own
/// input, waits for the step at once, and returns [`FLOW_OUTPUT`].
pub(super) const LINGER_FLOW: &str = "app.flows.linger";
/// The durable function that starts an [`ABORT_ONCE_TASK`] step with its
/// own input, waits for the step at once, and returns [`FLOW_OUTPUT`]
/// whatever the step's end.
pub(super) const NEIGHBOUR_FLOW: &str = "app.flows.neighbour";
/// The durable function that returns [`FLOW_OUTPUT`] at once: the child
/// workflow of [`GRAPH_FLOW`].
pub const LEAF_FLOW: &str = "app.flows.leaf";
/// The graph of two echo task nodes, a join over both and a child workflow
/// node of [`LEAF_FLOW`] after the join; its output is the child's output.
pub(super) const GRAPH_FLOW: &str = "app.graphs.fan_in";

/// The full name of the child test of the running test binary `program`, asked
/// once in a process.
///
/// # Panics
///
/// When `program` does not list its tests, or does not have exactly one child
/// test. A child started with a name that no test has would run nothing and end
/// with success, and the worker would wait for it until the end of its time.
fn child_test_of(program: &Path) -> &'static str {
    static NAME: OnceLock<String> = OnceLock::new();
    NAME.get_or_init(|| {
        let listed = std::process::Command::new(program)
            .args([CHILD_TEST_FUNCTION, "--list", "--format=terse"])
            .output()
            .unwrap_or_else(|error| panic!("{} lists its tests: {error}", program.display()));
        assert!(
            listed.status.success(),
            "{} does not list its tests: {:?}: {}",
            program.display(),
            listed.status,
            String::from_utf8_lossy(&listed.stderr)
        );
        match child_tests_in(&String::from_utf8_lossy(&listed.stdout)).as_slice() {
            [name] => name.clone(),
            found => panic!(
                "{} has {} tests with the name {CHILD_TEST_FUNCTION}, not one: {found:?}. The \
                 crate of a test that starts a core test child needs one test with this name, \
                 which calls serve_as_core_test_child",
                program.display(),
                found.len()
            ),
        }
    })
}

/// The full names of the child tests in `listing`, the terse list of a test
/// binary (`<name>: test` in each line). Pure.
fn child_tests_in(listing: &str) -> Vec<String> {
    listing
        .lines()
        .filter_map(|line| line.strip_suffix(": test"))
        .filter(|name| name.rsplit("::").next() == Some(CHILD_TEST_FUNCTION))
        .map(str::to_owned)
        .collect()
}

/// The command of a core test child whose processes record their pids in
/// `pid_directory`.
///
/// # Panics
///
/// When the running test binary has no child test ([`child_test_of`]).
pub fn core_test_child_command(pid_directory: &Path) -> ChildCommand {
    let program = match std::env::current_exe() {
        Ok(program) => program,
        Err(error) => panic!("the test binary path is read: {error}"),
    };
    let child_test = child_test_of(&program);
    ChildCommand {
        program,
        args: vec![
            child_test.into(),
            "--exact".into(),
            "--nocapture".into(),
            "--test-threads=1".into(),
            "--".into(),
            PID_DIRECTORY_ARGUMENT.into(),
            pid_directory.as_os_str().to_owned(),
            CHILD_MODE_ARGUMENT.into(),
        ],
    }
}

/// The pids that the children recorded in `pid_directory`: the files named
/// `<pid>.pid`. The boot failure flag ([`fail_the_next_boot`]) is no pid
/// file.
pub(super) fn recorded_child_pids(pid_directory: &Path) -> Vec<libc::pid_t> {
    let entries = std::fs::read_dir(pid_directory).expect("read the pid directory");
    entries
        .map(|entry| entry.expect("a file of the pid directory").file_name())
        .filter_map(|name| {
            name.to_string_lossy()
                .strip_suffix(".pid")
                .map(|pid| pid.parse().expect("a pid file is named by its pid"))
        })
        .collect()
}

/// The name of the boot failure flag in the pid directory of a core test
/// child.
const BOOT_FAILURE_FLAG: &str = "fail-next-boot";

/// The exit code of a core test child that found the boot failure flag: no
/// exit code of the child protocol, so the worker sees a child that ended
/// before it was ready.
const BOOT_FAILURE_EXIT_CODE: i32 = 3;

/// Makes the next core test child that starts with `pid_directory` end
/// before its ready frame: it finds the flag, removes it, and exits with
/// [`BOOT_FAILURE_EXIT_CODE`]. A later child boots as usual.
pub(super) fn fail_the_next_boot(pid_directory: &Path) {
    std::fs::write(pid_directory.join(BOOT_FAILURE_FLAG), b"").expect("write the boot flag");
}

/// Whether the boot failure flag of `pid_directory` is still there: no
/// child took it yet.
pub(super) fn next_boot_still_fails(pid_directory: &Path) -> bool {
    pid_directory.join(BOOT_FAILURE_FLAG).exists()
}

/// The name of the flag in the pid directory of a core test child that keeps
/// each later child in its boot.
const HELD_BOOT_FLAG: &str = "hold-boots";

/// The longest that a held child waits for the end of its worker or of the
/// hold: longer than each test that holds a boot.
const HELD_BOOT_BOUND: Duration = Duration::from_secs(120);

/// Keeps each core test child of `pid_directory` that starts from now on in its
/// boot: it sends no ready frame until the worker ends it.
pub(super) fn hold_the_later_boots(pid_directory: &Path) {
    std::fs::write(pid_directory.join(HELD_BOOT_FLAG), b"").expect("write the held boot flag");
}

/// Waits in the boot of this child while its pid directory holds the flag of
/// [`hold_the_later_boots`].
fn wait_while_boots_are_held(arguments: &[OsString]) {
    let flag = pid_directory_of(arguments).join(HELD_BOOT_FLAG);
    let started = std::time::Instant::now();
    while flag.exists() && started.elapsed() < HELD_BOOT_BOUND {
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The name of the flag in the pid directory of a core test child that stops
/// the host core of the child.
const HOST_CORE_STOP_FLAG: &str = "host-core-stopped";

/// Stops the host core of every core test child of `pid_directory`, now and
/// later: the next run that a child takes meets the stopped core, and the child
/// reports a failure of its worker code and ends itself.
pub(super) fn stop_the_host_core_of_the_children(pid_directory: &Path) {
    std::fs::write(pid_directory.join(HOST_CORE_STOP_FLAG), b"").expect("write the core stop flag");
}

/// The host core of this child: it runs until its pid directory holds the flag
/// of [`stop_the_host_core_of_the_children`].
fn host_core() -> HostCoreWatch {
    let arguments: Vec<OsString> = std::env::args_os().collect();
    let Some(at) = arguments
        .iter()
        .position(|argument| argument == PID_DIRECTORY_ARGUMENT)
    else {
        panic!("a core test child is started with its pid directory");
    };
    let flag = PathBuf::from(&arguments[at + 1]).join(HOST_CORE_STOP_FLAG);
    HostCoreWatch::Host(Arc::new(move || match flag.exists() {
        true => HostCoreState::Stopped(HostCoreStop {
            subject: "the core of the test child".to_owned(),
            cause: "its test stopped it".to_owned(),
        }),
        false => HostCoreState::Running,
    }))
}

/// The child test of this crate.
#[test]
fn the_core_test_child_serves_its_worker_in_child_mode() {
    serve_as_core_test_child();
}

#[test]
fn a_test_binary_tells_its_child_test_by_the_name_of_the_function() {
    let listing = format!(
        "a::tests::first: test\nclient::{CHILD_TEST_FUNCTION}: test\n\
         a::not_{CHILD_TEST_FUNCTION}: test\na::{CHILD_TEST_FUNCTION}: benchmark\n"
    );
    assert_eq!(
        child_tests_in(&listing),
        [format!("client::{CHILD_TEST_FUNCTION}")]
    );
    assert_eq!(child_tests_in(""), Vec::<String>::new());
}

/// The body of the child test of each crate. In child mode: serves the worker
/// that started this process with the test app, then exits with the code of the
/// child host. In a run of the test suite: does nothing.
pub fn serve_as_core_test_child() {
    let arguments: Vec<OsString> = std::env::args_os().collect();
    let Some(at) = arguments
        .iter()
        .position(|argument| argument == CHILD_MODE_ARGUMENT)
    else {
        return;
    };
    record_pid(&arguments);
    fail_boot_when_flagged(&arguments);
    wait_while_boots_are_held(&arguments);
    let _sites =
        perennial_core_db::db::statement_sites::watch_in_child(&pid_directory_of(&arguments));
    let program = arguments[0].clone();
    let child_arguments = std::iter::once(program).chain(arguments[at..].iter().cloned());
    let exit = match child_mode(child_arguments) {
        // SAFETY: `args` comes from the arguments of this process, which the
        // supervisor of the test wrote; the child test takes no other
        // descriptor of a number.
        ChildMode::Child(args) => unsafe { run_child_host(test_app(), args) },
        ChildMode::BadArguments(refused) => panic!("the child arguments are refused: {refused}"),
        ChildMode::Worker => panic!("the child mode argument was found and not read"),
    };
    std::process::exit(exit.exit_code());
}

/// The directory that the arguments of a core test child name.
fn pid_directory_of(arguments: &[OsString]) -> PathBuf {
    let Some(at) = arguments
        .iter()
        .position(|argument| argument == PID_DIRECTORY_ARGUMENT)
    else {
        panic!("a core test child is started with its pid directory");
    };
    PathBuf::from(&arguments[at + 1])
}

/// Records the pid of this child in the directory that its arguments name.
fn record_pid(arguments: &[OsString]) {
    let directory = pid_directory_of(arguments);
    let file = directory.join(format!("{}.pid", std::process::id()));
    std::fs::write(file, b"").expect("the child records its pid");
}

/// Ends this child before its ready frame when its pid directory holds the
/// boot failure flag, which it removes first ([`fail_the_next_boot`]).
fn fail_boot_when_flagged(arguments: &[OsString]) {
    let flag = pid_directory_of(arguments).join(BOOT_FAILURE_FLAG);
    if std::fs::remove_file(flag).is_ok() {
        std::process::exit(BOOT_FAILURE_EXIT_CODE);
    }
}

/// The app of the core test child.
fn test_app() -> ChildApp {
    let mut registry = TaskRegistry::new();
    let tasks: [(&str, Arc<dyn AsyncTaskFn>); 3] = [
        (ECHO_TASK, Arc::new(Echo)),
        (PAUSE_TASK, Arc::new(Pause)),
        (ABORT_ONCE_TASK, Arc::new(AbortOnce)),
    ];
    for (name, task) in tasks {
        registry
            .register(
                name,
                RegisteredTask::Async {
                    task,
                    metadata: TaskMetadata::default(),
                },
            )
            .expect("the task registers");
    }
    let mut workflows = test_flows();
    loss_bodies::register(&mut registry, &mut workflows);
    app_relay_bodies::register(&mut registry, &mut workflows);
    relay_bodies::register(&mut registry);
    late_call_bodies::register(&mut registry);
    left_call_bodies::register(&mut registry);
    timer_bodies::register(&mut registry, &mut workflows);
    segment_bodies::register(&mut registry, &mut workflows);
    let mut database_steps = BTreeMap::new();
    step_bodies::register(&mut database_steps, &mut workflows);
    parity_app::register(&mut registry, &mut database_steps, &mut workflows);
    walk_bodies::register(&mut registry, &mut workflows);
    lingering_wait_bodies::register(&mut workflows);
    let code = AppCode::new(AppCodeParts {
        tasks: registry,
        database_steps,
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    });
    ChildApp {
        code,
        host: ChildHostFacts {
            hostname: "core-test-child".to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: LeaseEndLog::TracingEvent,
            body_scope: BodyScopeSource::Scope(BodyScope::NoScope),
            handler_child: HandlerChildApp {
                handlers: recording_handlers(),
                start_hook: ChildStartHook::NoHook,
                ended_spans: HandlerSpanSource::Scope(EndedSpanScope::MakeSpans(Arc::new(
                    RecordingSpanMaker,
                ))),
            },
            event_loop: EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: host_core(),
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        },
    }
}

/// The workflows of the core test child that need no task of their own module.
fn test_flows() -> WorkflowCode {
    let mut workflows = WorkflowCode::new();
    let bodies = [
        (DURABLE_FLOW, durable_flow()),
        (CRASH_ONCE_FLOW, crash_once_flow()),
        (HELD_CRASH_ONCE_FLOW, crash_once_flow()),
        (SEAT_NOTIFY_FLOW, seat_notify_flow()),
        (
            LINGER_FLOW,
            step_then_wait_flow(PAUSE_TASK, StepEnd::MustSucceed),
        ),
        (
            NEIGHBOUR_FLOW,
            step_then_wait_flow(ABORT_ONCE_TASK, StepEnd::Any),
        ),
        (LEAF_FLOW, leaf_flow()),
    ];
    for (name, body) in bodies {
        register_test_durable(&mut workflows, name, body);
    }
    workflows
        .register_graph(&test_key(GRAPH_FLOW), Arc::new(fan_in_graph))
        .expect("the graph registers");
    workflows
}

/// The key of version 1 of the workflow `name` in the code registry of the
/// test child.
///
/// # Panics
///
/// When `name` is not a registered name: a defect of the test app.
pub(super) fn test_key(name: &str) -> WorkflowCodeKey {
    WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).expect("a short workflow name"),
        version: WorkflowVersionNumber::new(1).expect("1 is a workflow version"),
    }
}

/// Registers `body` as version 1 of the durable function `name`.
///
/// # Panics
///
/// When the name has code already: a defect of the test app.
pub(super) fn register_test_durable(
    workflows: &mut WorkflowCode,
    name: &str,
    body: Arc<dyn DurableBody>,
) {
    workflows
        .register_durable(test_key(name), body)
        .expect("the durable function registers");
}

/// The file in the pid directory where the handler of the test child
/// records the feed events that it gets, one wire event of the contract on
/// each line.
const HANDLER_EVENTS_FILE: &str = "handler-events.log";

/// The path of the file of the recorded handler events in `pid_directory`.
pub(super) fn handler_events_path(pid_directory: &Path) -> PathBuf {
    pid_directory.join(HANDLER_EVENTS_FILE)
}

/// The events that the handler of the test child recorded in
/// `pid_directory`: the wire text of each, in order. Empty when none was
/// recorded.
pub(super) fn recorded_handler_events(pid_directory: &Path) -> Vec<String> {
    match std::fs::read_to_string(handler_events_path(pid_directory)) {
        Ok(text) => text.lines().map(str::to_owned).collect(),
        Err(_absent) => Vec::new(),
    }
}

/// The file in the pid directory where the span maker of the test child
/// records the attempts that the worker ended, one on each line.
const HANDLER_SPANS_FILE: &str = "handler-spans.log";

/// The attempts that the span maker of the test child recorded in
/// `pid_directory`: `<task id> <seat end> <error code>` on each line, in
/// order. Empty when none was recorded.
pub(super) fn recorded_handler_spans(pid_directory: &Path) -> Vec<String> {
    match std::fs::read_to_string(pid_directory.join(HANDLER_SPANS_FILE)) {
        Ok(text) => text.lines().map(str::to_owned).collect(),
        Err(_absent) => Vec::new(),
    }
}

/// The span maker of the test child: it appends the task id, the seat end
/// and the error code of each attempt that the worker ended to
/// [`HANDLER_SPANS_FILE`] of the pid directory. The handler child makes no
/// span unless the worker's manifest asks for the spans of the attempts that
/// it ends.
struct RecordingSpanMaker;

impl EndedSpanMaker for RecordingSpanMaker {
    fn make(&self, attempt: &EndedAttempt<'_>) {
        use std::io::Write;
        let arguments: Vec<OsString> = std::env::args_os().collect();
        let Some(at) = arguments
            .iter()
            .position(|argument| argument == PID_DIRECTORY_ARGUMENT)
        else {
            panic!("the child has no pid directory argument");
        };
        let path = Path::new(&arguments[at + 1]).join(HANDLER_SPANS_FILE);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
        writeln!(
            file,
            "{} {} {}",
            attempt.task_id,
            attempt.seat_end.as_str(),
            attempt.error_code.as_str()
        )
        .unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
    }
}

/// The handlers of the test child: one that appends the wire text of each
/// feed event that it gets to [`HANDLER_EVENTS_FILE`] of the pid directory.
fn recording_handlers() -> EventHandlerSet {
    let mut handlers = EventHandlerSet::new();
    handlers
        .add_blocking::<FeedNotice>("test.record_notices".to_owned(), |notice| {
            record_notice(notice)
        })
        .expect("the recording handler registers");
    handlers
}

fn record_notice(notice: FeedNotice) -> Result<(), HandlerError> {
    use std::io::Write;
    let arguments: Vec<OsString> = std::env::args_os().collect();
    let Some(at) = arguments
        .iter()
        .position(|argument| argument == PID_DIRECTORY_ARGUMENT)
    else {
        return Err(HandlerError::new("the child has no pid directory argument"));
    };
    let path = handler_events_path(Path::new(&arguments[at + 1]));
    let wire = encode_event(&AnyEvent::from(notice)).map_err(HandlerError::new)?;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(HandlerError::new)?;
    writeln!(file, "{wire}").map_err(HandlerError::new)
}

/// The echo task: returns its input.
struct Echo;

impl AsyncTaskFn for Echo {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let output = args.to_vec();
        Box::pin(async move { RawTaskResult::Ok(ResultBlocks::from_vec(output)) })
    }
}

/// The JSON object of a task input, or `Null` for an input that is not
/// JSON (the echo inputs of the graph are `{}` or the step envelope).
fn input_value(input: &[u8]) -> Value {
    match serde_json::from_slice::<Value>(input) {
        Ok(value) => value,
        Err(_not_json) => Value::Null,
    }
}

/// The microseconds that a task input `{"micros": n}` names; 0 when it names
/// none.
fn pause_of(input: &[u8]) -> Duration {
    let micros = input_value(input)
        .get("micros")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Duration::from_micros(micros)
}

/// The time between two looks for the file that ends a pause.
const FILE_POLL: Duration = Duration::from_millis(20);

/// Returns when the file that `input` names exists; never when it names none.
async fn until_its_file_exists(input: &[u8]) {
    let file = input_value(input)
        .get("until_file")
        .and_then(Value::as_str)
        .map(PathBuf::from);
    match file {
        Some(file) => {
            while !file.exists() {
                tokio::time::sleep(FILE_POLL).await;
            }
        }
        None => std::future::pending().await,
    }
}

/// The pause task: pauses for its input's microseconds or until its input's
/// file exists, then returns its input.
struct Pause;

impl AsyncTaskFn for Pause {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let output = args.to_vec();
        Box::pin(async move {
            tokio::select! {
                () = tokio::time::sleep(pause_of(&output)) => {}
                () = until_its_file_exists(&output) => {}
            }
            RawTaskResult::Ok(ResultBlocks::from_vec(output))
        })
    }
}

/// The abort-once task: while the file that its input names exists, it
/// removes it, pauses for its input's microseconds and ends the process;
/// else it returns its input.
struct AbortOnce;

impl AsyncTaskFn for AbortOnce {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let output = args.to_vec();
        Box::pin(async move {
            let flag = input_value(&output)
                .get("abort_flag")
                .and_then(Value::as_str)
                .map(PathBuf::from);
            if let Some(flag) = flag {
                if std::fs::remove_file(&flag).is_ok() {
                    tokio::time::sleep(pause_of(&output)).await;
                    std::process::abort();
                }
            }
            RawTaskResult::Ok(ResultBlocks::from_vec(output))
        })
    }
}

/// What a step-then-wait flow requires of its step's end.
#[derive(Clone, Copy)]
enum StepEnd {
    MustSucceed,
    Any,
}

/// A durable function that starts `task` as a step with the run's input,
/// waits for the step at once (the step's entry is waiting and due when the
/// wake-up suspends), and returns [`FLOW_OUTPUT`].
fn step_then_wait_flow(task: &'static str, end: StepEnd) -> Arc<dyn DurableBody> {
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input = ctx.facts().input.clone();
            let handle = ctx.start_step(DurableTaskRequest::new(task, input)).await?;
            let outcome = ctx.await_step(handle).await?;
            match end {
                StepEnd::MustSucceed => {
                    let _output = succeeded("the paused step", outcome)?;
                }
                StepEnd::Any => {}
            }
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The leaf durable function: returns [`FLOW_OUTPUT`] at once.
fn leaf_flow() -> Arc<dyn DurableBody> {
    Arc::new(|_ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async { Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec())) })
    })
}

/// The graph of [`GRAPH_FLOW`]: echo nodes 0 and 1 (roots), the join 2 over
/// both, the child node 3 of [`LEAF_FLOW`] after the join; the run
/// completes with the child's output when node 3 succeeds.
fn fan_in_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    Ok(GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "left", GraphTaskNodeSpec::new(ECHO_TASK), vec![]),
            GraphNodeSpec::task(2, "right", GraphTaskNodeSpec::new(ECHO_TASK), vec![]),
            GraphNodeSpec::join(
                3,
                "both",
                GraphJoinRule::AllOf,
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            ),
            GraphNodeSpec::child(
                4,
                "leaf",
                GraphChildNodeSpec::new(LEAF_FLOW),
                vec![GraphEdge::succeeded(3)],
            ),
        ],
        end: GraphEndRule::all_of(Some(4), vec![GraphEdge::succeeded(4)]),
    })
}

/// The durable function of the end-to-end test: it starts the echo task as
/// a step and waits for it, sleeps [`FLOW_SLEEP`], records a value, and
/// returns [`FLOW_OUTPUT`].
fn durable_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let step = ctx
                .run_step(DurableTaskRequest::new(ECHO_TASK, STEP_INPUT.to_vec()))
                .await?;
            let output = succeeded("the echo step", step)?;
            if output != STEP_INPUT {
                return Err(code_raised("the echo step returned another value"));
            }
            ctx.sleep(DurableSleepRequest::after(FLOW_SLEEP)).await?;
            let recorded = ctx.record(|| br#""recorded""#.to_vec()).await?;
            let _stamp = succeeded("the recorded value", recorded)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The durable function whose wake-up ends its child process while the
/// file that its input names exists (the file is removed first, so the
/// next wake-up runs on), then records a value and returns
/// [`FLOW_OUTPUT`].
fn crash_once_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let flag = crash_flag_of(&ctx.facts().input)?;
            if std::fs::remove_file(&flag).is_ok() {
                std::process::abort();
            }
            let recorded = ctx.record(|| b"1".to_vec()).await?;
            let _survived = succeeded("the recorded value", recorded)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The crash flag file that the input `{"crash_flag": "<path>"}` names.
fn crash_flag_of(input: &[u8]) -> Result<PathBuf, DurableBodyError> {
    let value: Value = serde_json::from_slice(input)
        .map_err(|error| code_raised(&format!("the input is not JSON: {error}")))?;
    match value.get("crash_flag").and_then(Value::as_str) {
        Some(path) => Ok(PathBuf::from(path)),
        None => Err(code_raised("the input names no crash_flag")),
    }
}

/// The durable function of [`SEAT_NOTIFY_FLOW`]: it starts no task step, so
/// no other run on its worker notifies the shared freed-seat signal while a
/// test holds the settle task of its wake-up.
fn seat_notify_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let recorded = ctx.record(|| b"1".to_vec()).await?;
            let _value = succeeded("the recorded value", recorded)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The output of `what`, which the test app expects to succeed.
fn succeeded(what: &str, outcome: DurableStepOutcome) -> Result<Vec<u8>, DurableBodyError> {
    match outcome {
        DurableStepOutcome::Succeeded(output) => Ok(output),
        other @ (DurableStepOutcome::Failed { .. }
        | DurableStepOutcome::Cancelled { .. }
        | DurableStepOutcome::KeptRunning { .. }) => {
            Err(code_raised(&format!("{what} ended {other:?}")))
        }
    }
}

/// The quarantine of a body that raised `message`.
fn code_raised(message: &str) -> DurableBodyError {
    DurableBodyError::Quarantine(
        perennial_core_store::workflow_engine::quarantine::QuarantineDetail::code_raised(
            perennial_core_store::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
            message,
        ),
    )
}
