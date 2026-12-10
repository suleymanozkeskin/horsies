//! The core test child: the test binary of this crate started again in
//! child mode, as a Rust worker binary starts itself. Its app registers one
//! task body and the durable function bodies of the wake-up tests, written
//! in Rust, by name and version.
//!
//! The worker of a test runs [`core_test_child_command`]: the test binary
//! with the exact name of [`the_core_test_child_serves_its_worker_in_child_mode`]
//! as its filter, then `--`, the directory where each child records its
//! pid, and the child mode argument, after which the spawner appends the
//! socket descriptor and the worker pid. The test harness takes every
//! argument after `--` as one more filter, which names no test. In a run of
//! the test suite, the test finds no child mode argument and ends at once.

use std::ffi::OsString;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::broker::client_family::ClientFamily;
use crate::core::registry::task::TaskRegistry;
use crate::core::task::fn_trait::{AsyncTaskFn, TaskMetadata};
use crate::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use crate::process_exit::ProcessExit;
use crate::worker::executor::child_host::{
    child_mode, run_child_host, test_producer_manifest, BodyScope, ChildApp, ChildLogSetup,
    ChildMode, ChildStartHook, ChildWorkflows, DurableBody, DurableBodyFuture, EventLoopWatch,
    HandlerChildApp, HostCoreWatch, CHILD_MODE_ARGUMENT,
};
use crate::worker::executor::supervisor::ChildCommand;
use crate::workflow_engine::durable::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableSleepRequest, DurableStepOutcome,
    DurableTaskRequest,
};

/// The exact name of the test that serves as the core test child.
const CHILD_TEST: &str =
    "worker::from_manifest::test_child::the_core_test_child_serves_its_worker_in_child_mode";
/// The argument before the directory where each child records its pid.
const PID_DIRECTORY_ARGUMENT: &str = "--horsies-test-child-pids";

/// The task of the test app: it returns its input.
pub(super) const ECHO_TASK: &str = "app.tasks.echo";
/// The durable function of the end-to-end test.
pub(super) const DURABLE_FLOW: &str = "app.flows.durable";
/// The durable function whose first wake-up ends its child process.
pub(super) const CRASH_ONCE_FLOW: &str = "app.flows.crash_once";
/// The input of the task step of [`DURABLE_FLOW`].
pub(super) const STEP_INPUT: &[u8] = br#"{"n":1}"#;
/// The sleep of [`DURABLE_FLOW`] between its task step and its record.
pub(super) const FLOW_SLEEP: Duration = Duration::from_secs(1);
/// The output of both durable functions.
pub(super) const FLOW_OUTPUT: &[u8] = br#"{"done":true}"#;

/// The command of a core test child whose processes record their pids in
/// `pid_directory`.
pub(super) fn core_test_child_command(pid_directory: &Path) -> ChildCommand {
    let program = match std::env::current_exe() {
        Ok(program) => program,
        Err(error) => panic!("the test binary path is read: {error}"),
    };
    ChildCommand {
        program,
        args: vec![
            CHILD_TEST.into(),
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

/// The pids that the children recorded in `pid_directory`.
pub(super) fn recorded_child_pids(pid_directory: &Path) -> Vec<libc::pid_t> {
    let entries = std::fs::read_dir(pid_directory).expect("read the pid directory");
    entries
        .map(|entry| {
            let name = entry.expect("a pid file").file_name();
            name.to_string_lossy()
                .trim_end_matches(".pid")
                .parse()
                .expect("a pid file is named by its pid")
        })
        .collect()
}

/// In child mode: serves the worker that started this process with the
/// test app, then exits with the code of the child host. In a run of the
/// test suite: does nothing.
#[test]
fn the_core_test_child_serves_its_worker_in_child_mode() {
    let arguments: Vec<OsString> = std::env::args_os().collect();
    let Some(at) = arguments
        .iter()
        .position(|argument| argument == CHILD_MODE_ARGUMENT)
    else {
        return;
    };
    record_pid(&arguments);
    let program = arguments[0].clone();
    let child_arguments = std::iter::once(program).chain(arguments[at..].iter().cloned());
    let exit = match child_mode(child_arguments) {
        ChildMode::Child(args) => run_child_host(test_app(), args),
        ChildMode::BadArguments(refused) => panic!("the child arguments are refused: {refused}"),
        ChildMode::Worker => panic!("the child mode argument was found and not read"),
    };
    std::process::exit(exit.exit_code());
}

/// Records the pid of this child in the directory that its arguments name.
fn record_pid(arguments: &[OsString]) {
    let Some(at) = arguments
        .iter()
        .position(|argument| argument == PID_DIRECTORY_ARGUMENT)
    else {
        panic!("a core test child is started with its pid directory");
    };
    let directory = PathBuf::from(&arguments[at + 1]);
    let file = directory.join(format!("{}.pid", std::process::id()));
    std::fs::write(file, b"").expect("the child records its pid");
}

/// The app of the core test child.
fn test_app() -> ChildApp {
    let mut registry = TaskRegistry::new();
    registry
        .register(
            ECHO_TASK,
            RegisteredTask::Async {
                task: Arc::new(Echo),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the echo task registers");
    let mut workflows = ChildWorkflows::none();
    workflows
        .register_durable(DURABLE_FLOW, 1, durable_flow())
        .expect("the durable flow registers");
    workflows
        .register_durable(CRASH_ONCE_FLOW, 1, crash_once_flow())
        .expect("the crash-once flow registers");
    ChildApp {
        registry: Arc::new(registry),
        hostname: "core-test-child".to_owned(),
        start_hook: ChildStartHook::NoHook,
        producer_manifest: test_producer_manifest(),
        log_setup: ChildLogSetup::NoSetup,
        family: ClientFamily::Rust,
        body_scope: BodyScope::NoScope,
        handler_child: HandlerChildApp::without_handlers(),
        event_loop: EventLoopWatch::RuntimeOnly,
        exit: ProcessExit::Standard,
        host_core: HostCoreWatch::NoHostCore,
        workflows,
    }
}

/// The echo task: returns its input.
struct Echo;

impl AsyncTaskFn for Echo {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let output = args.to_vec();
        Box::pin(async move { RawTaskResult::Ok(ResultBlocks::from_vec(output)) })
    }
}

/// The durable function of the end-to-end test: it starts the echo task as
/// a step and waits for it, sleeps [`FLOW_SLEEP`], records a value, and
/// returns [`FLOW_OUTPUT`].
fn durable_flow() -> DurableBody {
    Arc::new(|ctx: &mut DurableContext| -> DurableBodyFuture<'_> {
        Box::pin(async move {
            let step = ctx
                .run_task(DurableTaskRequest::new(ECHO_TASK, STEP_INPUT.to_vec()))
                .await?;
            let output = succeeded("the echo step", step)?;
            if output != STEP_INPUT {
                return Err(code_raised("the echo step returned another value"));
            }
            ctx.sleep(DurableSleepRequest::after(FLOW_SLEEP)).await?;
            let recorded = ctx.record("stamp", || br#""recorded""#.to_vec()).await?;
            let _stamp = succeeded("the recorded value", recorded)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The durable function whose wake-up ends its child process while the
/// file that its input names exists (the file is removed first, so the
/// next wake-up runs on), then records a value and returns
/// [`FLOW_OUTPUT`].
fn crash_once_flow() -> DurableBody {
    Arc::new(|ctx: &mut DurableContext| -> DurableBodyFuture<'_> {
        Box::pin(async move {
            let flag = crash_flag_of(ctx.input())?;
            if std::fs::remove_file(&flag).is_ok() {
                std::process::abort();
            }
            let recorded = ctx.record("survived", || b"1".to_vec()).await?;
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

/// The output of `what`, which the test app expects to succeed.
fn succeeded(what: &str, outcome: DurableStepOutcome) -> Result<Vec<u8>, DurableBodyError> {
    match outcome {
        DurableStepOutcome::Succeeded(output) => Ok(output),
        other @ (DurableStepOutcome::Failed { .. }
        | DurableStepOutcome::Cancelled
        | DurableStepOutcome::Released) => Err(code_raised(&format!("{what} ended {other:?}"))),
    }
}

/// The quarantine of a body that raised `message`.
fn code_raised(message: &str) -> DurableBodyError {
    DurableBodyError::Quarantine(
        crate::workflow_engine::quarantine::QuarantineDetail::code_raised(
            crate::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
            message,
        ),
    )
}
