//! Test support: one isolated run in the test process, as a Rust child runs
//! it (`seats::run_isolated`): the start write, the refusal or the body, the
//! result envelope, the finalizing marker, and the result frame. Tests of
//! the worker drive a run end to end with it, then hand the reported end to
//! the outcome writer, as the parent does.

use std::os::unix::net::UnixStream;
use std::sync::Arc;

use super::body_scope::BodyScope;
use super::host::{ChildApp, ChildLogSetup, ChildStartHook};
use super::host_core::HostCoreWatch;
use super::link::{read_frame, FrameWriter};
use super::run::HostContext;
use super::run_work::RunScope;
use super::seats::{run_isolated, RunAfter};
use crate::broker::PostgresBroker;
use crate::core::registry::task::TaskRegistry;
use crate::process_exit::ProcessExit;
use crate::worker::executor::protocol::{
    decode_child_frame, ChildFrame, FrameReader, RunEnd, RunFrame,
};

/// The pid that the start of an in-process run writes.
pub(crate) const IN_PROCESS_PID: i32 = 4242;

/// The host name that the start of an in-process run writes.
pub(crate) const IN_PROCESS_HOSTNAME: &str = "in-process-host";

/// Run `run` with the tasks of `registry` on `broker`, and return the end
/// that the result frame reports.
///
/// Panics when the run sends any frame other than its result first (a body
/// that left work alive sends `body_returned`): a defect of the test.
pub(crate) async fn run_isolated_in_process(
    broker: Arc<PostgresBroker>,
    registry: Arc<TaskRegistry>,
    run: RunFrame,
) -> RunEnd {
    run_isolated_in_process_scoped(broker, registry, run, BodyScope::NoScope).await
}

/// [`run_isolated_in_process`] with the body scope `body_scope` around the
/// body of the run.
pub(crate) async fn run_isolated_in_process_scoped(
    broker: Arc<PostgresBroker>,
    registry: Arc<TaskRegistry>,
    run: RunFrame,
    body_scope: BodyScope,
) -> RunEnd {
    let (ours, theirs) = UnixStream::pair().expect("a socket pair");
    let writer =
        FrameWriter::start(ours, 16, ProcessExit::Standard).expect("the frame writer starts");
    let context = HostContext {
        broker,
        app: Arc::new(ChildApp {
            registry,
            hostname: IN_PROCESS_HOSTNAME.to_owned(),
            start_hook: ChildStartHook::NoHook,
            producer_manifest: super::producer::test_producer_manifest(),
            log_setup: ChildLogSetup::NoSetup,
            family: crate::ClientFamily::Rust,
            body_scope,
            handler_child: super::HandlerChildApp::without_handlers(),
            event_loop: super::EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
        }),
        pid: IN_PROCESS_PID,
        writer,
        held_runs: super::claim_lease::HeldRuns::default(),
    };
    let scope = RunScope::new(run.task_attempt());
    let after = run_isolated(&context, run, &scope).await;
    assert_eq!(
        after,
        RunAfter::ServesOn,
        "a child with no host core serves on"
    );
    let frame = tokio::task::spawn_blocking(move || {
        let mut reader = FrameReader::new();
        let mut stream = &theirs;
        let raw = match read_frame(&mut stream, &mut reader) {
            Ok(raw) => raw,
            Err(end) => panic!("the run sent no frame: {end:?}"),
        };
        match decode_child_frame(&raw.meta, raw.body) {
            Ok(frame) => frame,
            Err(refusal) => panic!("the run sent a frame that does not decode: {refusal}"),
        }
    })
    .await
    .expect("the frame read ends");
    match frame {
        ChildFrame::Result(result) => result.end,
        other => panic!("expected the result frame of the run, got {other:?}"),
    }
}
