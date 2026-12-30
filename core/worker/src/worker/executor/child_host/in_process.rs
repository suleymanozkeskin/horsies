//! Test support: one isolated run in the test process, as a Rust child runs
//! it (`seats::run_isolated`): begun-attempt execution with zero database
//! connection, the refusal or the body, the result envelope, and the result
//! frame.

use std::os::unix::net::UnixStream;
use std::sync::Arc;

use super::body_scope::{BodyScope, BodyScopeSource};
use super::host::{ChildHostFacts, ChildLogSetup};
use super::host_core::HostCoreWatch;
use super::link::read_frame;
use super::run::{ClaimHolder, HostContext};
use super::run_work::RunScope;
use super::seats::{run_isolated, RunAfter};
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    decode_child_frame, ChildFrame, FrameReader, RunEnd, RunFrame,
};
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::process_exit::ProcessExit;

/// The pid of an in-process run.
pub(crate) const IN_PROCESS_PID: i32 = 4242;

/// The host name of an in-process run.
pub(crate) const IN_PROCESS_HOSTNAME: &str = "in-process-host";

/// Run `run` with the tasks of `registry` (zero database connection), and
/// return the end that the result frame reports.
///
/// Panics when the run sends any frame other than its result first (a body
/// that left work alive sends `body_returned`): a defect of the test.
#[allow(dead_code)]
pub(crate) async fn run_isolated_in_process(registry: TaskRegistry, run: RunFrame) -> RunEnd {
    run_isolated_in_process_scoped(registry, run, BodyScope::NoScope).await
}

/// [`run_isolated_in_process`] with the body scope `body_scope` around the
/// body of the run.
pub(crate) async fn run_isolated_in_process_scoped(
    registry: TaskRegistry,
    run: RunFrame,
    body_scope: BodyScope,
) -> RunEnd {
    let (ours, theirs) = UnixStream::pair().expect("a socket pair");
    let writer =
        FrameWriter::start(ours, 16, ProcessExit::Standard).expect("the frame writer starts");
    let context = HostContext {
        code: Arc::new(perennial_core_durable::host::AppCode::of_tasks(registry)),
        host: Arc::new(ChildHostFacts {
            hostname: IN_PROCESS_HOSTNAME.to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: super::LeaseEndLog::TracingEvent,
            body_scope: BodyScopeSource::Scope(body_scope.clone()),
            handler_child: super::HandlerChildApp::without_handlers(),
            event_loop: super::EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        }),
        body_scope,
        relay: super::relay::ChildRelay::new(writer.clone()),
        writer,
        held_runs: super::run_lease::HeldRuns::default(),
        wake_ups: super::wake_up_seat::WakeUpDatabase::NoDatabase,
        body_hosting:
            perennial_core_durable::host::running_body::wake_up_host::BodyHosting::RuntimeTasks,
        claimed_by: ClaimHolder::Worker,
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
