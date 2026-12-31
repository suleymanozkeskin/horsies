//! A child whose span exporter cannot be built boots and serves without
//! spans: the real child host on the socket of a worker parent, for a task
//! child and for the handler child. No database and no collector.
//!
//! The module runs in a process of its own: a task child marks its process as
//! one that runs task bodies, and it installs the span sink of the process.

use std::io::Write;
use std::os::fd::IntoRawFd;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use super::args::ChildArgs;
use super::body_scope::BodyScopeSource;
use super::ended_spans::HandlerSpanSource;
use super::event_loop::EventLoopWatch;
use super::handlers::{EventHandlerSet, HandlerChildApp};
use super::host::{run_child_host, ChildApp, ChildHostExit, ChildHostFacts, ChildLogSetup};
use super::host_core::HostCoreWatch;
use super::link::read_frame;
use crate::worker::executor::protocol::{
    decode_child_frame, encode_parent_frame, ChildFrame, ChildKind, ChildLogLevel, ChildPool,
    ChildProgram, FrameReader, InitFrame, IsolatedChild, NoticeForwarding, ParentFrame,
    PoolMaxSize, PoolMinSize, ProcessId, StartHookLimit, StoredValueLimitBytes,
};
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_durable::host::AppCode;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_model::worker_manifest::WorkerEndedSpans;
use perennial_core_operations::client_calls::config::OtlpEndpointText;
use perennial_core_store::test_support::LogCapture;

const OWN_PROCESS: OwnProcess = OwnProcess::of_module(
    "worker::executor::child_host::boot_without_spans_tests",
    "bs_",
);

/// The longest wait of a test for the first frame of a child.
const FRAME_WAIT: Duration = Duration::from_secs(10);

/// An isolated child on the plain task path: it opens no database.
fn isolated_child() -> ChildKind {
    ChildKind::Isolated(IsolatedChild {
        pool: ChildPool {
            min_size: PoolMinSize::new(0).expect("0 is a pool min size"),
            max_size: PoolMaxSize::new(1).expect("1 is a pool max size"),
            check: false,
        },
    })
}

/// The init frame of a child of `child_kind` whose worker exports spans to
/// `endpoint`.
fn init_of(child_kind: ChildKind, endpoint: &str) -> InitFrame {
    InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: None,
        process_name: "perennial-child".to_owned(),
        start_hook: StartHookLimit::NoStartHook,
        stored_value_limit: StoredValueLimitBytes::new(1_048_576)
            .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind,
        notice_forwarding: NoticeForwarding::NotForwarded,
        ended_spans: WorkerEndedSpans::MakeSpans {
            endpoint: OtlpEndpointText::new(endpoint.to_owned()).expect("a text in the bounds"),
        },
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    }
}

/// An app with no task and no handler, whose children take the span setting
/// of the worker, as every client does.
fn app() -> ChildApp {
    ChildApp {
        code: AppCode::of_tasks(TaskRegistry::new()),
        host: ChildHostFacts {
            hostname: "boot-without-spans".to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: super::LeaseEndLog::TracingEvent,
            body_scope: BodyScopeSource::WorkerSetting,
            handler_child: HandlerChildApp {
                handlers: EventHandlerSet::new(),
                start_hook: ChildStartHook::NoHook,
                ended_spans: HandlerSpanSource::WorkerSetting,
            },
            event_loop: EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        },
    }
}

/// Runs the child host on `init` and on the stop frame after it: how it ended,
/// and its first frame.
fn boot_and_stop(init: InitFrame) -> (ChildHostExit, ChildFrame) {
    let (child_end, parent_end) = UnixStream::pair().expect("a socket pair");
    // Never closed: the control thread of the child ends the process when it
    // reads the end of the socket.
    let mut parent: &'static UnixStream = Box::leak(Box::new(parent_end));
    for frame in [ParentFrame::Init(init), ParentFrame::Stop] {
        let bytes = encode_parent_frame(&frame).expect("the frame encodes");
        parent
            .write_all(&bytes.to_bytes())
            .expect("the parent side writes");
    }
    // SAFETY: getppid takes no argument.
    let parent_pid = u32::try_from(unsafe { libc::getppid() }).expect("a parent pid");
    // SAFETY: `into_raw_fd` gives the host the only owner of the child end of
    // the pair.
    let exit = unsafe {
        run_child_host(
            app(),
            ChildArgs {
                socket_fd: child_end.into_raw_fd(),
                worker_pid: ProcessId::new(parent_pid).expect("a parent pid in bounds"),
            },
        )
    };
    parent
        .set_read_timeout(Some(FRAME_WAIT))
        .expect("the read timeout is set");
    let raw = match read_frame(&mut parent, &mut FrameReader::new()) {
        Ok(raw) => raw,
        Err(end) => panic!("the child sent no frame: {end:?}"),
    };
    let first = decode_child_frame(&raw.meta, raw.body).expect("the first frame decodes");
    (exit, first)
}

#[test]
fn the_boots_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

/// An exporter that cannot be built costs the child its spans and nothing
/// else: the child sends its ready frame, serves until the stop frame and logs
/// the cause once. An exporter that can be built logs nothing.
#[test]
fn a_child_whose_span_exporter_cannot_be_built_boots_and_logs_it_once() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    for child_kind in [isolated_child(), ChildKind::Handler] {
        for (endpoint, warnings) in [("http://a b", 1), ("http://127.0.0.1:1/v1/traces", 0)] {
            let log = LogCapture::new();
            let _default = log.set_default();

            let (exit, first) = boot_and_stop(init_of(child_kind, endpoint));

            assert_eq!(
                exit,
                ChildHostExit::Stopped,
                "{child_kind:?} with {endpoint:?}: {first:?}"
            );
            assert!(
                matches!(first, ChildFrame::Ready(_)),
                "{child_kind:?} with {endpoint:?}: {first:?}"
            );
            let lines =
                log.lines_starting(tracing::Level::WARN, "this child exports no attempt span");
            assert_eq!(
                lines.len(),
                warnings,
                "{child_kind:?} with {endpoint:?}: {lines:?}"
            );
        }
    }
}
