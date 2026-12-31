//! The run lease of a task child: the verdict of the watch, the clock
//! that the control thread fills, the count of the runs of the shared serve
//! loops, and, in probe processes, the exit with the run-lease code at
//! the end of a lease that no renewal moved, also when the log of the cause
//! cannot be written, and through the real child host.

use std::future::Future;
use std::io::{BufRead, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, TimeZone, Utc};
use uuid::Uuid;

use super::args::ChildArgs;
use super::cancel_tests::{
    async_task, async_work, begun_attempt, blocking_task, context_with, dispatch, returns_one,
    run_frame as cancel_run_frame, shared_run_frame, thread_work, ChildFrames, LONG_TIMEOUT_MICROS,
    TASK_NAME, WORKER_ID,
};
use super::host::{run_child_host, ChildApp, ChildHostFacts, ChildLogSetup};
use super::host_core::HostCoreWatch;
use super::link::{read_frame, start_control_thread, LeaseIntake};
use super::run_lease::{
    lease_end_line, lease_verdict, start_lease_watch, HeldRuns, LeaseEndLog, LeaseState,
    LeaseVerdict, RunLeaseClock, LEASE_END_LOG_BOUND, LEASE_WATCH_TICK,
};
use super::seats::{
    seat_threads_for_test, serve_isolated, serve_shared_async, serve_shared_thread, PollWatch,
    TaskServeEnd,
};
use crate::worker::executor::protocol::{
    decode_child_frame, encode_parent_frame, ChildFrame, ChildKind, ChildLogLevel, ChildPool,
    ChildProgram, FrameReader, InitFrame, IsolatedChild, IsolatedWork, ParentFrame, PoolMaxSize,
    PoolMinSize, ProcessId, RunEnd, RunFrame, RunLease, RunLeaseMicros, RunRef, TaskInputText,
    RUN_LEASE_ENDED_EXIT_CODE,
};
use perennial_core_model::client_settings::app_settings::LogFormat;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};
use perennial_core_model::events::{AttemptNumber, AttemptStart, MaxRetries, QueueName, RunTrace};
use perennial_core_model::process_exit::{ExitDrain, ProcessExit};

/// The lease of the probes that must end: short, and many watch ticks long.
const SHORT_LEASE_MICROS: u64 = 300_000;
/// How often the renewing probe renews, and for how long.
const RENEW_EVERY: Duration = Duration::from_millis(100);
const RENEW_FOR: Duration = Duration::from_millis(1_200);
/// How long the probes that must not end wait before they exit 0.
const NO_EXIT_WAIT: Duration = Duration::from_secs(1);
/// The exit code of a probe that waited and was not ended by the watch.
const PROBE_LIVED_EXIT_CODE: i32 = 0;
/// The longest run of a probe.
const PROBE_WAIT: Duration = Duration::from_secs(20);
const PROBE_ENV: &str = "PERENNIAL_TEST_RUN_LEASE_PROBE";
/// The task and begin time of a serve probe.
const PROBE_TASK_ID_ENV: &str = "PERENNIAL_TEST_RUN_LEASE_PROBE_TASK_ID";
const PROBE_BEGUN_AT_ENV: &str = "PERENNIAL_TEST_RUN_LEASE_PROBE_BEGUN_AT";
/// The text a probe prints right before it sends the lease that must end
/// it; the test counts the probe's time from the line that holds it (the
/// test harness writes the name of the test at the start of that line).
const LEASE_SENT_MARKER: &str = "run-lease-probe: lease sent";
/// The lines of a probe's output that the test reads at most.
const MAX_PROBE_LINES: usize = 1_000;
/// The exit code of a serve probe that the lease watch did not end within
/// [`PROBE_WAIT`].
const PROBE_TIMED_OUT_EXIT_CODE: i32 = 3;
/// The chunk that fills the pipe of a probe's standard error, and the most
/// chunks written: far past the largest pipe buffer of Linux (1 MiB) and
/// macOS (64 KiB).
const STDERR_FILL_CHUNK_BYTES: usize = 4_096;
const STDERR_FILL_MAX_CHUNKS: usize = 1_024;
/// The sleep of the bodies of the serve probes: past every bound here.
const BODY_SLEEP: Duration = Duration::from_secs(600);
/// The seats of the shared serve probes, the frames their control thread
/// hands on ahead, and the threads of their runtime.
const PROBE_SEATS: usize = 2;
const PROBE_FRAME_BOUND: usize = 16;
const PROBE_RUNTIME_THREADS: usize = 2;
const PROBE_TEST: &str = "worker::executor::child_host::run_lease_tests::run_lease_probe";
/// The descriptor number of the child's socket in the `child-host` probe.
const PROBE_SOCKET_FD_ENV: &str = "PERENNIAL_TEST_RUN_LEASE_PROBE_SOCKET_FD";
/// The stack, in bytes, of the thread that runs the real child host in the `child-host` probe. Not set:
/// the host runs on the main thread of the probe process.
const PROBE_HOST_STACK_ENV: &str = "PERENNIAL_TEST_RUN_LEASE_PROBE_HOST_STACK_BYTES";
/// The stack of the thread that the Rust client and the TypeScript package start their child host on:
/// the default stack of a Rust thread (`std::thread::Builder` with no size).
const CLIENT_HOST_THREAD_STACK_BYTES: usize = 2 * 1024 * 1024;
/// The most child frames a test reads before the frame it waits for.
const MAX_CHILD_FRAMES: usize = 64;
/// The time between two checks of a probe process that may have ended.
const PROBE_POLL_INTERVAL: Duration = Duration::from_millis(5);
/// A lease far past every test: the run frames of the count tests.
const LONG_LEASE_MICROS: u64 = 600_000_000;

fn lease_micros(micros: u64) -> RunLease {
    RunLease::Until {
        remaining_micros: RunLeaseMicros::new(micros).unwrap(),
    }
}

// ---------------------------------------------------------------------------
// The verdict of the watch
// ---------------------------------------------------------------------------

#[test]
fn a_child_with_no_run_ignores_its_lease() {
    let now = Instant::now();
    for state in [
        LeaseState::NoneReceived,
        LeaseState::NotEnforced,
        LeaseState::EndsAt(now - Duration::from_secs(60)),
        LeaseState::EndsAt(now + Duration::from_secs(60)),
    ] {
        assert_eq!(
            lease_verdict(state, 0, now),
            LeaseVerdict::NoRunHeld,
            "{state:?}"
        );
    }
}

#[test]
fn a_lease_that_is_not_enforced_never_ends() {
    let now = Instant::now();
    assert_eq!(
        lease_verdict(LeaseState::NotEnforced, 3, now),
        LeaseVerdict::NotEnforced
    );
}

#[test]
fn a_lease_holds_until_its_end_and_ends_with_the_runs_held() {
    let now = Instant::now();
    let end = now + Duration::from_millis(250);
    assert_eq!(
        lease_verdict(LeaseState::EndsAt(end), 1, now),
        LeaseVerdict::Holds {
            left: Duration::from_millis(250)
        },
    );
    assert_eq!(
        lease_verdict(LeaseState::EndsAt(end), 2, end),
        LeaseVerdict::Ended {
            runs: 2,
            overdue: Duration::ZERO
        },
    );
    assert_eq!(
        lease_verdict(LeaseState::EndsAt(end), 1, end + Duration::from_millis(40)),
        LeaseVerdict::Ended {
            runs: 1,
            overdue: Duration::from_millis(40)
        },
    );
}

#[test]
fn a_run_before_any_lease_reads_as_no_lease_yet() {
    assert_eq!(
        lease_verdict(LeaseState::NoneReceived, 1, Instant::now()),
        LeaseVerdict::NoLeaseYet,
    );
}

// ---------------------------------------------------------------------------
// The clock and the runs held
// ---------------------------------------------------------------------------

#[test]
fn the_clock_counts_a_lease_from_its_receipt_and_a_renewal_replaces_it() {
    let clock = RunLeaseClock::new();
    assert_eq!(clock.read(), LeaseState::NoneReceived);
    let received = Instant::now();
    clock.receive(lease_micros(1_000_000), received);
    assert_eq!(
        clock.read(),
        LeaseState::EndsAt(received + Duration::from_millis(1_000))
    );
    let renewed = received + Duration::from_millis(500);
    clock.receive(lease_micros(200_000), renewed);
    assert_eq!(
        clock.read(),
        LeaseState::EndsAt(renewed + Duration::from_millis(200)),
        "a shorter newer lease replaces a longer older one",
    );
    clock.receive(RunLease::NotEnforced, renewed);
    assert_eq!(clock.read(), LeaseState::NotEnforced);
}

#[test]
fn a_held_run_counts_until_its_guard_drops() {
    let held = HeldRuns::default();
    let shared_count = held.counter();
    let first = held.hold_one();
    let second = held.hold_one();
    assert_eq!(held.count(), 2);
    assert_eq!(shared_count.load(std::sync::atomic::Ordering::Acquire), 2);
    drop(first);
    assert_eq!(held.count(), 1);
    drop(second);
    assert_eq!(held.count(), 0);
}

// ---------------------------------------------------------------------------
// The control thread
// ---------------------------------------------------------------------------

fn run_frame(run_lease: RunLease) -> ParentFrame {
    ParentFrame::Run {
        run: RunFrame {
            task_id: Uuid::from_u128(7),
            task_name: "app.tasks.leased".to_owned(),
            queue_name: QueueName::cut("default"),
            attempt: AttemptNumber::SMALLEST,
            max_retries: MaxRetries::SMALLEST,
            worker_id: WORKER_ID,
            claim_generation: 1,
            begun_at: Utc.with_ymd_and_hms(2026, 12, 1, 9, 30, 0).unwrap(),
            retention_class_id: 1,
            tree_root: uuid::Uuid::from_u128(0x7007),
            operation_chain_root: uuid::Uuid::from_u128(0x7007),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: 1,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            trace: RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        run_lease,
    }
}

fn write_parent_frame(mut parent: &UnixStream, frame: &ParentFrame) {
    parent
        .write_all(&encode_parent_frame(frame).unwrap().to_bytes())
        .expect("the parent side writes");
}

/// A socket pair whose parent's end stays open for the rest of the test
/// process, also when the test fails: at its close the control thread would
/// end the whole test process with the parent-gone code.
fn pair_with_parent_end_kept() -> (UnixStream, std::mem::ManuallyDrop<UnixStream>) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    (ours, std::mem::ManuallyDrop::new(theirs))
}

/// The control thread records the lease of a run frame and hands the run
/// on; it records a `run_lease` frame and does not hand it on, so the
/// next frame the serve loop gets is the one after it.
#[test]
fn the_control_thread_records_each_lease_and_keeps_renewals_from_the_serve_loop() {
    let (ours, theirs) = pair_with_parent_end_kept();
    let clock = RunLeaseClock::new();
    let mut frames = start_control_thread(
        ours,
        FrameReader::new(),
        4,
        ProcessExit::Standard,
        LeaseIntake::Record(clock.clone()),
        super::relay::ReplyIntake::NotServed,
    )
    .expect("the control thread starts");

    let before_run = Instant::now();
    write_parent_frame(&theirs, &run_frame(lease_micros(60_000_000)));
    match frames.blocking_recv() {
        Some(ParentFrame::Run { run, .. }) => assert_eq!(run.task_id, Uuid::from_u128(7)),
        other => panic!("expected the run frame, got {other:?}"),
    }
    let LeaseState::EndsAt(first_end) = clock.read() else {
        panic!(
            "the lease of the run frame was not recorded: {:?}",
            clock.read()
        );
    };
    assert!(first_end >= before_run + Duration::from_millis(60_000));

    write_parent_frame(&theirs, &ParentFrame::RunLease(RunLease::NotEnforced));
    write_parent_frame(&theirs, &ParentFrame::Stop);
    assert_eq!(frames.blocking_recv(), Some(ParentFrame::Stop));
    assert_eq!(clock.read(), LeaseState::NotEnforced);
}

/// The handler child hands every frame on: it holds no run, and its serve
/// loop refuses a lease frame.
#[test]
fn the_handler_child_hands_a_lease_frame_on() {
    let (ours, theirs) = pair_with_parent_end_kept();
    let mut frames = start_control_thread(
        ours,
        FrameReader::new(),
        4,
        ProcessExit::Standard,
        LeaseIntake::HandOnAll,
        super::relay::ReplyIntake::NotServed,
    )
    .expect("the control thread starts");
    write_parent_frame(&theirs, &ParentFrame::RunLease(lease_micros(5_000)));
    assert_eq!(
        frames.blocking_recv(),
        Some(ParentFrame::RunLease(lease_micros(5_000)))
    );
}

// ---------------------------------------------------------------------------
// The exit, in probe processes
// ---------------------------------------------------------------------------

/// What a probe keeps alive while the watch may end it: the parent's end
/// of the socket (its close would end the child as parent-gone), the
/// frames that the control thread hands on, and the held runs.
struct ProbeChild {
    parent: UnixStream,
    _frames: tokio::sync::mpsc::Receiver<ParentFrame>,
    _runs: Vec<super::run_lease::HeldRun>,
}

/// Start a control thread that records leases, and the lease watch with
/// `runs` runs held, both with the immediate exit. The watch writes its
/// cause per `log`.
fn start_probe_child(runs: usize, log: LeaseEndLog) -> ProbeChild {
    let exit = ProcessExit::Immediate(ExitDrain::OutputOnly);
    let (ours, parent) = UnixStream::pair().unwrap();
    let clock = RunLeaseClock::new();
    let held = HeldRuns::default();
    let runs = (0..runs).map(|_| held.hold_one()).collect();
    start_lease_watch(clock.clone(), held, log).expect("the lease watch starts");
    let frames = start_control_thread(
        ours,
        FrameReader::new(),
        4,
        exit,
        LeaseIntake::Record(clock),
        super::relay::ReplyIntake::NotServed,
    )
    .expect("the control thread starts");
    ProbeChild {
        parent,
        _frames: frames,
        _runs: runs,
    }
}

/// The monotonic clock of the operating system in nanoseconds. Parent and
/// child share it, so the time from the child's lease send to its exit carries
/// no pipe-read scheduling lag.
fn monotonic_nanos() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, aligned out-parameter for `clock_gettime`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    assert_eq!(rc, 0, "clock_gettime(CLOCK_MONOTONIC) failed");
    let secs = u64::try_from(ts.tv_sec).expect("monotonic seconds are non-negative");
    let nsecs = u64::try_from(ts.tv_nsec).expect("monotonic nanoseconds are non-negative");
    secs.saturating_mul(1_000_000_000).saturating_add(nsecs)
}

/// Print [`LEASE_SENT_MARKER`] with the OS monotonic timestamp in nanoseconds:
/// the probe sends the lease that must end it right after, so the test measures
/// `(parent_exit_mono - probe_sent_mono)` without pipe-read lag.
fn mark_lease_sent() {
    println!("{LEASE_SENT_MARKER} {}", monotonic_nanos());
    let _flushed = std::io::stdout().flush();
}

/// End the probe with [`PROBE_TIMED_OUT_EXIT_CODE`] after [`PROBE_WAIT`],
/// for a probe whose main thread waits in a serve loop.
fn start_probe_timeout() {
    let _timeout = std::thread::spawn(|| {
        std::thread::sleep(PROBE_WAIT);
        std::process::exit(PROBE_TIMED_OUT_EXIT_CODE);
    });
}

/// The serve loop of a serve probe.
#[derive(Debug, Clone, Copy)]
enum ServeKind {
    Isolated,
    SharedAsync,
    SharedThread,
}

impl ServeKind {
    fn case(self) -> &'static str {
        match self {
            Self::Isolated => "serve-isolated",
            Self::SharedAsync => "serve-shared-async",
            Self::SharedThread => "serve-shared-thread",
        }
    }
}

/// An async body that sleeps past every bound of the probes.
struct SleepsAsync;

impl AsyncTaskFn for SleepsAsync {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            tokio::time::sleep(BODY_SLEEP).await;
            returns_one()
        })
    }
}

/// A blocking body that sleeps past every bound of the probes.
struct SleepsBlocking;

impl BlockingTaskFn for SleepsBlocking {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        std::thread::sleep(BODY_SLEEP);
        returns_one()
    }
}

/// The begun attempt that a serve probe runs: task id and begin time, from
/// the probe's environment (zero database connection).
struct ProbeRow {
    task_id: Uuid,
    begun_at: DateTime<Utc>,
}

fn probe_row() -> ProbeRow {
    let read = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is set"));
    ProbeRow {
        task_id: read(PROBE_TASK_ID_ENV).parse().expect("a task id"),
        begun_at: DateTime::parse_from_rfc3339(&read(PROBE_BEGUN_AT_ENV))
            .expect("a begin timestamp")
            .with_timezone(&Utc),
    }
}

/// The run frame of `row` for `kind`, with the lease of [`SHORT_LEASE_MICROS`].
fn serve_run_frame(kind: ServeKind, row: &ProbeRow) -> ParentFrame {
    let run_lease = lease_micros(SHORT_LEASE_MICROS);
    let run = RunRef {
        dispatch: dispatch(1),
        task_id: row.task_id,
    };
    match kind {
        ServeKind::Isolated => ParentFrame::Run {
            run: cancel_run_frame(row.task_id, row.begun_at),
            run_lease,
        },
        ServeKind::SharedAsync => ParentFrame::SharedRun {
            run: shared_run_frame(run, row.begun_at, async_work(LONG_TIMEOUT_MICROS)),
            run_lease,
        },
        ServeKind::SharedThread => ParentFrame::SharedRun {
            run: shared_run_frame(run, row.begun_at, thread_work(LONG_TIMEOUT_MICROS)),
            run_lease,
        },
    }
}

/// The body of a serve probe: zero database pool, real serve loop and lease
/// watch.
fn serve_probe(kind: ServeKind) {
    let row = probe_row();
    start_probe_timeout();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(PROBE_RUNTIME_THREADS)
        .enable_all()
        .build()
        .expect("the probe runtime starts");
    runtime.block_on(async move {
        let task = match kind {
            ServeKind::Isolated | ServeKind::SharedAsync => async_task(SleepsAsync),
            ServeKind::SharedThread => blocking_task(SleepsBlocking),
        };
        let (context, _child_frames) = context_with(task);
        let exit = ProcessExit::Immediate(ExitDrain::OutputOnly);
        let (ours, parent) = UnixStream::pair().unwrap();
        let clock = RunLeaseClock::new();
        start_lease_watch(
            clock.clone(),
            context.held_runs.clone(),
            LeaseEndLog::TracingEvent,
        )
        .expect("the lease watch starts");
        let mut frames = start_control_thread(
            ours,
            FrameReader::new(),
            PROBE_FRAME_BOUND,
            exit,
            LeaseIntake::Record(clock),
            super::relay::ReplyIntake::NotServed,
        )
        .expect("the control thread starts");
        mark_lease_sent();
        write_parent_frame(&parent, &serve_run_frame(kind, &row));
        let end = match kind {
            ServeKind::Isolated => serve_isolated(context, &mut frames).await,
            ServeKind::SharedAsync => {
                serve_shared_async(
                    context,
                    PollWatch::without_thread(Instant::now()),
                    &mut frames,
                    PROBE_SEATS,
                )
                .await
            }
            ServeKind::SharedThread => {
                serve_shared_thread(
                    context,
                    &mut frames,
                    PROBE_SEATS,
                    seat_threads_for_test(PROBE_SEATS),
                )
                .await
            }
        };
        drop(parent);
        panic!("the serve loop ended with {end:?} before the lease watch ended the probe");
    });
}

/// The body of the `child-host` probe: the real child host serves on the
/// socket of [`PROBE_SOCKET_FD_ENV`], with the test process as its worker
/// parent, and one task of [`TASK_NAME`] whose body sleeps past every
/// bound. It returns only when the child host returned.
fn child_host_probe(fast_return: bool) {
    let fd = std::env::var(PROBE_SOCKET_FD_ENV)
        .expect("the socket descriptor is set")
        .parse()
        .expect("a descriptor number");
    // SAFETY: getppid takes no argument.
    let parent_pid = u32::try_from(unsafe { libc::getppid() }).expect("a parent pid");
    let mut registry = TaskRegistry::new();
    let task = if fast_return {
        async_task(ReturnsAsync)
    } else {
        async_task(SleepsAsync)
    };
    registry
        .register(TASK_NAME, task)
        .expect("one task registers");
    let app = ChildApp {
        code: perennial_core_durable::host::AppCode::of_tasks(registry),
        host: ChildHostFacts {
            hostname: "run-lease-probe".to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: super::LeaseEndLog::TracingEvent,
            body_scope: super::BodyScopeSource::Scope(super::BodyScope::NoScope),
            handler_child: super::HandlerChildApp::without_handlers(),
            event_loop: super::EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Immediate(ExitDrain::OutputOnly),
            host_core: HostCoreWatch::NoHostCore,
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        },
    };
    let args = ChildArgs {
        socket_fd: fd,
        worker_pid: ProcessId::new(parent_pid).expect("a parent pid in bounds"),
    };
    let end = match std::env::var(PROBE_HOST_STACK_ENV) {
        // SAFETY: the test passed the socket of `PROBE_SOCKET_FD_ENV` to this
        // probe process, and nothing else in the probe owns it.
        Err(_) => unsafe { run_child_host(app, args) },
        Ok(bytes) => std::thread::Builder::new()
            .name("perennial-child-host".to_owned())
            .stack_size(bytes.parse().expect("a stack size in bytes"))
            // SAFETY: as in the arm above; only this thread runs the host.
            .spawn(move || unsafe { run_child_host(app, args) })
            .expect("the host thread starts")
            .join()
            .expect("the child host ends without a panic"),
    };
    if fast_return {
        std::process::exit(end.exit_code());
    }
    panic!("the child host returned {end:?} before the lease watch ended the probe");
}

/// The init frame of an isolated plain-task Rust child: ZERO database
/// configuration, ZERO child DB pool.
fn probe_init() -> InitFrame {
    InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: None,
        process_name: "perennial-child".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind: ChildKind::Isolated(IsolatedChild {
            pool: ChildPool {
                min_size: PoolMinSize::new(0).expect("a min_size"),
                max_size: PoolMaxSize::new(1).expect("a max_size"),
                check: false,
            },
        }),
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    }
}

/// Read the child frames of `parent` until the ready frame.
fn until_ready(parent: &UnixStream) {
    parent
        .set_read_timeout(Some(PROBE_WAIT))
        .expect("the read timeout is set");
    let mut reader = FrameReader::new();
    let mut stream = parent;
    for _ in 0..MAX_CHILD_FRAMES {
        let raw = match read_frame(&mut stream, &mut reader) {
            Ok(raw) => raw,
            Err(end) => panic!("the child host sent no ready frame: {end:?}"),
        };
        match decode_child_frame(&raw.meta, raw.body) {
            Ok(ChildFrame::Ready(_)) => return,
            Ok(ChildFrame::BootFailed(failed)) => {
                panic!("the child host failed to boot: {failed:?}")
            }
            Ok(_other) => {}
            Err(refusal) => panic!("the child host sent a frame that does not decode: {refusal}"),
        }
    }
    panic!("the child host sent {MAX_CHILD_FRAMES} frames and no ready frame");
}

/// The exit status of `process` within `bound`; a process still running at
/// the bound is killed and gives `None`.
fn exit_code_within(process: &mut std::process::Child, bound: Duration) -> Option<i32> {
    let until = Instant::now() + bound;
    while Instant::now() < until {
        match process.try_wait().expect("the probe process is waited on") {
            Some(status) => return status.code(),
            None => std::thread::sleep(PROBE_POLL_INTERVAL),
        }
    }
    let _killed = process.kill();
    let _reaped = process.wait();
    None
}

/// Run the `child-host` probe as the worker parent of the real child host:
/// the init frame on the test database `url`, the wait for the ready
/// frame, then the run frame of the claimed row `task_id` with the lease of
/// [`SHORT_LEASE_MICROS`] and no renewal. The time counts from that send.
fn run_child_host_probe(
    task_id: Uuid,
    begun_at: DateTime<Utc>,
    host_stack_bytes: Option<usize>,
) -> ProbeRun {
    let (parent, child_end) = UnixStream::pair().expect("a socket pair");
    let child_fd = child_end.as_raw_fd();
    let mut command = std::process::Command::new(std::env::current_exe().expect("the test binary"));
    let _command = command
        .args(["--exact", PROBE_TEST, "--nocapture", "--test-threads=1"])
        .env(PROBE_ENV, "child-host")
        .env(PROBE_SOCKET_FD_ENV, child_fd.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    if let Some(bytes) = host_stack_bytes {
        let _command = command.env(PROBE_HOST_STACK_ENV, bytes.to_string());
    }
    // SAFETY: the closure runs in the forked child before exec and calls
    // only fcntl, which is async-signal-safe, on a descriptor the child
    // inherited: it clears close-on-exec, so the probe keeps the socket.
    unsafe {
        let _command = command.pre_exec(move || match libc::fcntl(child_fd, libc::F_SETFD, 0) {
            -1 => Err(std::io::Error::last_os_error()),
            _ => Ok(()),
        });
    }
    let mut process = command.spawn().expect("the probe process runs");
    drop(child_end);
    write_parent_frame(&parent, &ParentFrame::Init(probe_init()));
    until_ready(&parent);
    let sent = Instant::now();
    write_parent_frame(
        &parent,
        &ParentFrame::Run {
            run: cancel_run_frame(task_id, begun_at),
            run_lease: lease_micros(SHORT_LEASE_MICROS),
        },
    );
    let code = exit_code_within(&mut process, PROBE_WAIT);
    let after_lease_sent = sent.elapsed();
    drop(parent);
    ProbeRun {
        code,
        after_lease_sent,
        stderr: StderrOfProbe::NotRead,
    }
}

/// A log that writes each error event to the standard error with one
/// blocking write, as the Rust client's log does.
struct BlockingStderrLog;

impl tracing::Subscriber for BlockingStderrLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::ERROR
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let _written = writeln!(std::io::stderr(), "error: {}", event.metadata().name());
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

/// Set the `O_NONBLOCK` flag of the descriptor `fd` to `nonblocking`.
fn set_nonblocking(fd: i32, nonblocking: bool) {
    // SAFETY: fcntl on a descriptor number with integer arguments.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert_ne!(flags, -1, "the flags of descriptor {fd} read");
    let flags = match nonblocking {
        true => flags | libc::O_NONBLOCK,
        false => flags & !libc::O_NONBLOCK,
    };
    // SAFETY: as above.
    let set = unsafe { libc::fcntl(fd, libc::F_SETFL, flags) };
    assert_ne!(set, -1, "the flags of descriptor {fd} are set");
}

/// Fill the pipe of the standard error, so that a blocking write to it
/// blocks until a reader drains it: write with the descriptor non-blocking
/// until the pipe refuses a write, then make it blocking again. Panics when
/// the standard error takes [`STDERR_FILL_MAX_CHUNKS`] chunks: it is no
/// pipe.
fn fill_stderr_pipe() {
    let chunk = [b'x'; STDERR_FILL_CHUNK_BYTES];
    set_nonblocking(libc::STDERR_FILENO, true);
    let mut refused = false;
    for _ in 0..STDERR_FILL_MAX_CHUNKS {
        // SAFETY: `chunk` is valid for `chunk.len()` bytes for the call.
        let written =
            unsafe { libc::write(libc::STDERR_FILENO, chunk.as_ptr().cast(), chunk.len()) };
        if written == -1 {
            match std::io::Error::last_os_error().kind() {
                std::io::ErrorKind::WouldBlock => {
                    refused = true;
                    break;
                }
                std::io::ErrorKind::Interrupted => {}
                other => panic!("a write to the standard error failed: {other:?}"),
            }
        }
    }
    set_nonblocking(libc::STDERR_FILENO, false);
    assert!(refused, "the standard error of the probe is no pipe");
}

/// The body of the `lease-ends-stderr-full` probe. It never writes to the
/// standard error itself: when the watch does not end it within
/// [`PROBE_WAIT`], it exits with [`PROBE_TIMED_OUT_EXIT_CODE`] at once.
fn stderr_full_probe() {
    tracing::subscriber::set_global_default(BlockingStderrLog).expect("the probe log installs");
    fill_stderr_pipe();
    let child = start_probe_child(1, LeaseEndLog::TracingEvent);
    mark_lease_sent();
    write_parent_frame(
        &child.parent,
        &ParentFrame::RunLease(lease_micros(SHORT_LEASE_MICROS)),
    );
    std::thread::sleep(PROBE_WAIT);
    // SAFETY: `_exit` takes an int and ends the process; no stream is
    // written, so a full standard error cannot hold it.
    unsafe { libc::_exit(PROBE_TIMED_OUT_EXIT_CODE) }
}

/// The body of the probes whose watch writes one line of `format`. It never
/// writes to the standard error itself: when the watch does not end it within
/// [`PROBE_WAIT`], it exits with [`PROBE_TIMED_OUT_EXIT_CODE`] at once.
fn line_probe(format: LogFormat) {
    let child = start_probe_child(1, LeaseEndLog::StandardError(format));
    mark_lease_sent();
    write_parent_frame(
        &child.parent,
        &ParentFrame::RunLease(lease_micros(SHORT_LEASE_MICROS)),
    );
    std::thread::sleep(PROBE_WAIT);
    // SAFETY: `_exit` takes an int and ends the process; no stream is
    // written, so a full standard error cannot hold it.
    unsafe { libc::_exit(PROBE_TIMED_OUT_EXIT_CODE) }
}

/// The body of the probe processes. Without the variable it returns at
/// once.
///
/// - `lease-ends`: one run held; one `run_lease` frame of
///   [`SHORT_LEASE_MICROS`]; no renewal.
/// - `run-frame-lease`: one run held; the run frame brings the lease of
///   [`SHORT_LEASE_MICROS`]; no renewal.
/// - `lease-renewed`: one run held; a renewal of [`SHORT_LEASE_MICROS`] every
///   [`RENEW_EVERY`] for [`RENEW_FOR`], then none.
/// - `no-run`: no run held; a lease of 1 ms; the probe exits 0 after
///   [`NO_EXIT_WAIT`].
/// - `not-enforced`: one run held; the lease is not enforced; the probe
///   exits 0 after [`NO_EXIT_WAIT`].
/// - `lease-ends-stderr-full`: as `lease-ends`, with a log that writes each
///   error to the standard error with a blocking write, and a standard
///   error that is a full pipe ([`stderr_full_probe`]).
/// - `line-text`, `line-json`: as `lease-ends`, with the cause as one line of
///   that format on the standard error.
/// - `line-stderr-full`: as `line-text`, with a standard error that is a full
///   pipe: the line blocks.
/// - `serve-isolated`, `serve-shared-async`, `serve-shared-thread`: the
///   serve loop of that kind holds the run ([`serve_probe`]).
/// - `child-host`: the real child host (`run_child_host`) on the socket
///   that the test passes; the test is its parent ([`child_host_probe`]).
#[test]
fn run_lease_probe() {
    let Some(case) = std::env::var_os(PROBE_ENV) else {
        return;
    };
    let _alive = match case.to_str() {
        Some("lease-ends") => {
            let child = start_probe_child(1, LeaseEndLog::TracingEvent);
            mark_lease_sent();
            write_parent_frame(
                &child.parent,
                &ParentFrame::RunLease(lease_micros(SHORT_LEASE_MICROS)),
            );
            child
        }
        Some("run-frame-lease") => {
            let child = start_probe_child(1, LeaseEndLog::TracingEvent);
            mark_lease_sent();
            write_parent_frame(&child.parent, &run_frame(lease_micros(SHORT_LEASE_MICROS)));
            child
        }
        Some("lease-renewed") => {
            let child = start_probe_child(1, LeaseEndLog::TracingEvent);
            mark_lease_sent();
            let until = Instant::now() + RENEW_FOR;
            while Instant::now() < until {
                write_parent_frame(
                    &child.parent,
                    &ParentFrame::RunLease(lease_micros(SHORT_LEASE_MICROS)),
                );
                std::thread::sleep(RENEW_EVERY);
            }
            child
        }
        Some("no-run") => {
            let child = start_probe_child(0, LeaseEndLog::TracingEvent);
            mark_lease_sent();
            write_parent_frame(&child.parent, &ParentFrame::RunLease(lease_micros(1_000)));
            std::thread::sleep(NO_EXIT_WAIT);
            std::process::exit(PROBE_LIVED_EXIT_CODE);
        }
        Some("not-enforced") => {
            let child = start_probe_child(1, LeaseEndLog::TracingEvent);
            mark_lease_sent();
            write_parent_frame(&child.parent, &ParentFrame::RunLease(RunLease::NotEnforced));
            std::thread::sleep(NO_EXIT_WAIT);
            std::process::exit(PROBE_LIVED_EXIT_CODE);
        }
        Some("line-text") => return line_probe(LogFormat::Text),
        Some("line-json") => return line_probe(LogFormat::Json),
        Some("line-stderr-full") => {
            fill_stderr_pipe();
            return line_probe(LogFormat::Text);
        }
        Some("lease-ends-stderr-full") => return stderr_full_probe(),
        Some("child-host") => return child_host_probe(false),
        Some("child-host-zero-db") => return child_host_probe(true),
        Some("serve-isolated") => return serve_probe(ServeKind::Isolated),
        Some("serve-shared-async") => return serve_probe(ServeKind::SharedAsync),
        Some("serve-shared-thread") => return serve_probe(ServeKind::SharedThread),
        other => panic!("unknown probe case {other:?}"),
    };
    std::thread::sleep(PROBE_WAIT);
    panic!("the lease watch did not end the process");
}

/// How a probe process ended: its exit code, and the time from its
/// [`LEASE_SENT_MARKER`] line to its exit.
struct ProbeRun {
    code: Option<i32>,
    after_lease_sent: Duration,
    stderr: StderrOfProbe,
}

/// What a probe wrote to its standard error, as far as the test knows.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StderrOfProbe {
    /// The test did not read it.
    NotRead,
    /// The whole text ([`ProbeStderr::ReadAtTheEnd`]).
    Read(String),
}

impl ProbeRun {
    /// The text on the standard error. Panics when the test did not read it.
    fn stderr_text(&self) -> &str {
        match &self.stderr {
            StderrOfProbe::Read(text) => text,
            StderrOfProbe::NotRead => panic!("the test did not read the standard error"),
        }
    }
}

/// The standard error of a probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeStderr {
    /// Written to the null device.
    Discarded,
    /// A pipe that the test holds open and never reads.
    UnreadPipe,
    /// A pipe that the test reads after the end of the probe: the probe
    /// writes less than the pipe holds.
    ReadAtTheEnd,
}

/// Run the probe `case` with the extra environment `env`.
fn probe_with(case: &str, env: &[(&str, String)]) -> ProbeRun {
    probe_with_stderr(case, env, ProbeStderr::Discarded)
}

/// Run the probe `case` with the extra environment `env` and the standard
/// error `stderr`.
fn probe_with_stderr(case: &str, env: &[(&str, String)], stderr: ProbeStderr) -> ProbeRun {
    let mut command = std::process::Command::new(std::env::current_exe().expect("the test binary"));
    let _command = command
        .args(["--exact", PROBE_TEST, "--nocapture", "--test-threads=1"])
        .env(PROBE_ENV, case)
        .stdout(std::process::Stdio::piped())
        .stderr(match stderr {
            ProbeStderr::Discarded => std::process::Stdio::null(),
            ProbeStderr::UnreadPipe | ProbeStderr::ReadAtTheEnd => std::process::Stdio::piped(),
        });
    for (name, value) in env {
        let _command = command.env(name, value);
    }
    let mut process = command.spawn().expect("the probe process runs");
    // Held open until the probe ended.
    let stderr_pipe = process.stderr.take();
    let stdout = process.stdout.take().expect("the probe's output is piped");
    let mut lines = std::io::BufReader::new(stdout).lines();
    let mut sent = None;
    for _ in 0..MAX_PROBE_LINES {
        match lines.next() {
            Some(Ok(line)) if line.contains(LEASE_SENT_MARKER) => {
                let marker_ns = line
                    .split_once(LEASE_SENT_MARKER)
                    .and_then(|(_, rest)| rest.trim().parse::<u64>().ok())
                    .unwrap_or_else(|| panic!("no monotonic timestamp in {line:?}"));
                sent = Some(marker_ns);
                break;
            }
            Some(Ok(_other_line)) => {}
            Some(Err(error)) => panic!("cannot read the output of the probe {case}: {error}"),
            None => break,
        }
    }
    let Some(sent_ns) = sent else {
        panic!(
            "the probe {case} ended or wrote {MAX_PROBE_LINES} lines before it sent its lease: \
             {:?}",
            process.wait()
        );
    };
    // The rest of the output is read on a thread of its own, so the probe
    // never waits on a full pipe.
    let drain = std::thread::spawn(move || lines.take(MAX_PROBE_LINES).for_each(drop));
    let status = process.wait().expect("the probe process ends");
    let after_lease_sent = Duration::from_nanos(monotonic_nanos().saturating_sub(sent_ns));
    let _drained = drain.join();
    let stderr = match (stderr, stderr_pipe) {
        (ProbeStderr::ReadAtTheEnd, Some(mut pipe)) => {
            let mut text = String::new();
            let _length = pipe
                .read_to_string(&mut text)
                .expect("the standard error of the probe is text");
            StderrOfProbe::Read(text)
        }
        (ProbeStderr::ReadAtTheEnd, None) => panic!("the standard error of the probe is piped"),
        (ProbeStderr::Discarded | ProbeStderr::UnreadPipe, _) => StderrOfProbe::NotRead,
    };
    ProbeRun {
        code: status.code(),
        after_lease_sent,
        stderr,
    }
}

/// The exit code of the probe `case` and the time from its lease to its
/// exit.
fn probe(case: &str) -> ProbeRun {
    probe_with(case, &[])
}

/// The POSIX `PIPE_BUF`: the size up to which one write to a pipe is whole
/// or not at all.
const POSIX_PIPE_BUF: usize = 512;

/// The line of the cause is one write to a pipe for every value: it is never
/// cut in the middle.
#[test]
fn the_lease_end_line_is_shorter_than_one_atomic_pipe_write() {
    let at = Utc.with_ymd_and_hms(2026, 11, 25, 12, 0, 0).unwrap();
    for format in [LogFormat::Text, LogFormat::Json] {
        let longest = lease_end_line(format, at, u32::MAX, usize::MAX, u64::MAX);
        assert!(
            longest.len() < POSIX_PIPE_BUF,
            "{format:?}: {} bytes",
            longest.len()
        );
        assert_eq!(longest.matches('\n').count(), 1, "{format:?}");
        assert!(longest.ends_with('\n'), "{format:?}");
    }
}

/// The text that both formats give for a lease that ended while one run was
/// held.
const LINE_OF_ONE_RUN: &str =
    "ms ago while the child holds 1 run(s): the worker confirmed no claim";

#[test]
fn a_child_that_writes_its_cause_as_text_leaves_the_line_before_it_exits() {
    let run = probe_with_stderr("line-text", &[], ProbeStderr::ReadAtTheEnd);
    assert_ended_at_lease("line-text", &run, Duration::from_micros(SHORT_LEASE_MICROS));
    assert!(
        run.stderr_text().starts_with("Perennial child "),
        "{:?}",
        run.stderr
    );
    assert!(
        run.stderr_text().contains(LINE_OF_ONE_RUN),
        "{:?}",
        run.stderr
    );
}

#[test]
fn a_child_that_writes_its_cause_as_json_leaves_the_line_before_it_exits() {
    let run = probe_with_stderr("line-json", &[], ProbeStderr::ReadAtTheEnd);
    assert_ended_at_lease("line-json", &run, Duration::from_micros(SHORT_LEASE_MICROS));
    let line: serde_json::Value = serde_json::from_str(run.stderr_text()).expect("one JSON line");
    assert_eq!(line["level"], "ERROR");
    assert_eq!(line["logger"], "perennial.worker");
    let message = line["message"].as_str().expect("the message is a text");
    assert!(message.contains(LINE_OF_ONE_RUN), "{message:?}");
}

/// The longest time from the end of a lease to the exit of the child that
/// the tests accept: the minimum liveness margin separating self-stop from
/// the reaper.
fn exit_slack() -> Duration {
    Duration::from_micros(perennial_core_model::core::config::recovery::LIVENESS_MARGIN_MIN_MICROS)
}

/// The probe ended with the run-lease code, no earlier than `lease_end`
/// after its lease was sent and at most [`exit_slack`] after it.
fn assert_ended_at_lease(case: &str, run: &ProbeRun, lease_end: Duration) {
    assert_eq!(run.code, Some(RUN_LEASE_ENDED_EXIT_CODE), "{case}");
    assert!(
        run.after_lease_sent >= lease_end,
        "{case}: the child ended {:?} after its lease was sent, before its lease end {lease_end:?}",
        run.after_lease_sent,
    );
    assert!(
        run.after_lease_sent <= lease_end + exit_slack(),
        "{case}: the child ended {:?} after its lease was sent, more than {:?} after its lease \
         end {lease_end:?}",
        run.after_lease_sent,
        exit_slack(),
    );
}

/// A missed renewal: the child that holds a run ends itself at the end of
/// its lease with the run-lease exit code, within a few watch ticks.
#[test]
fn a_child_whose_lease_ends_while_it_holds_a_run_exits_with_the_lease_code() {
    assert_eq!(RUN_LEASE_ENDED_EXIT_CODE, 83);
    assert_ended_at_lease(
        "lease-ends",
        &probe("lease-ends"),
        Duration::from_micros(SHORT_LEASE_MICROS),
    );
}

/// The run frame brings the first lease: a parent that sends no renewal
/// after the run frame still has its child end at that lease.
#[test]
fn the_lease_of_the_run_frame_ends_the_child_with_no_renewal() {
    assert_ended_at_lease(
        "run-frame-lease",
        &probe("run-frame-lease"),
        Duration::from_micros(SHORT_LEASE_MICROS),
    );
}

/// Renewals keep the child running past many lease lengths; once they stop,
/// the child ends at the end of the last lease. The last renewal goes out
/// at most one renewal step before the renewals stop.
#[test]
fn renewals_keep_the_child_running_until_they_stop() {
    let run = probe("lease-renewed");
    assert_eq!(run.code, Some(RUN_LEASE_ENDED_EXIT_CODE));
    let short_lease = Duration::from_micros(SHORT_LEASE_MICROS);
    let earliest = RENEW_FOR - RENEW_EVERY + short_lease;
    let latest = RENEW_FOR + short_lease + exit_slack();
    assert!(
        run.after_lease_sent >= earliest && run.after_lease_sent <= latest,
        "the child ended {:?} after the first renewal, outside {earliest:?}..={latest:?}",
        run.after_lease_sent,
    );
}

/// The line of the cause blocks (the standard error is a full pipe): the child
/// still ends at its lease, within the budget.
#[test]
fn a_child_whose_line_blocks_still_exits_at_its_lease() {
    assert_ended_at_lease(
        "line-stderr-full",
        &probe_with_stderr("line-stderr-full", &[], ProbeStderr::UnreadPipe),
        Duration::from_micros(SHORT_LEASE_MICROS),
    );
}

/// The log of the cause blocks (the log writes to a standard error that is
/// a full pipe): the child still ends at its lease, within the budget.
#[test]
fn a_child_whose_log_blocks_still_exits_at_its_lease() {
    assert_ended_at_lease(
        "lease-ends-stderr-full",
        &probe_with_stderr("lease-ends-stderr-full", &[], ProbeStderr::UnreadPipe),
        Duration::from_micros(SHORT_LEASE_MICROS),
    );
}

#[test]
fn a_child_with_no_run_lives_past_its_lease() {
    assert_eq!(probe("no-run").code, Some(PROBE_LIVED_EXIT_CODE));
}

#[test]
fn a_child_whose_lease_is_not_enforced_lives_on() {
    assert_eq!(probe("not-enforced").code, Some(PROBE_LIVED_EXIT_CODE));
}

/// A run that the real serve loop of `kind` took counts for the lease: with
/// no renewal, the child ends at the end of the lease of its run frame.
async fn a_run_of_the_serve_loop_ends_the_child_at_its_lease(kind: ServeKind) {
    let (task_id, begun_at) = begun_attempt();
    let env = [
        (PROBE_TASK_ID_ENV, task_id.to_string()),
        (
            PROBE_BEGUN_AT_ENV,
            begun_at.to_rfc3339_opts(SecondsFormat::Micros, true),
        ),
    ];
    let run = tokio::task::spawn_blocking(move || probe_with(kind.case(), &env))
        .await
        .expect("the probe runner does not panic");
    assert_ended_at_lease(kind.case(), &run, Duration::from_micros(SHORT_LEASE_MICROS));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_of_the_isolated_serve_loop_ends_the_child_at_its_lease() {
    a_run_of_the_serve_loop_ends_the_child_at_its_lease(ServeKind::Isolated).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_of_the_shared_async_serve_loop_ends_the_child_at_its_lease() {
    a_run_of_the_serve_loop_ends_the_child_at_its_lease(ServeKind::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_of_the_shared_thread_serve_loop_ends_the_child_at_its_lease() {
    a_run_of_the_serve_loop_ends_the_child_at_its_lease(ServeKind::SharedThread).await;
}

/// The real child host (`run_child_host`) counts the run of its serve loop
/// in the runs that its lease watch reads: with no renewal, the child ends
/// at the end of the lease of its run frame, with zero database connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_child_host_counts_its_runs_for_its_lease_watch() {
    let (task_id, begun_at) = begun_attempt();
    let run = tokio::task::spawn_blocking(move || run_child_host_probe(task_id, begun_at, None))
        .await
        .expect("the probe runner does not panic");
    assert_ended_at_lease(
        "child-host",
        &run,
        Duration::from_micros(SHORT_LEASE_MICROS),
    );
}

/// The real child host runs on the thread that the Rust client and the TypeScript package start it on
/// (the default stack of a Rust thread, in a debug build): it boots, serves a run, and ends at the lease.
/// A stack that is too small ends the probe by a signal, not by the lease code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_child_host_serves_a_run_on_the_thread_that_the_clients_start_it_on() {
    let (task_id, begun_at) = begun_attempt();
    let run = tokio::task::spawn_blocking(move || {
        run_child_host_probe(task_id, begun_at, Some(CLIENT_HOST_THREAD_STACK_BYTES))
    })
    .await
    .expect("the probe runner does not panic");
    assert_ended_at_lease(
        "child-host-on-a-client-thread",
        &run,
        Duration::from_micros(SHORT_LEASE_MICROS),
    );
}

/// Protocol v11 plain task path: a real child host boots with
/// `InitFrame { database: None, .. }`, opens ZERO database connections,
/// executes an already-begun plain task, returns its result envelope with
/// `begun_at`, and exits 0 on `Stop`.
#[test]
fn a_plain_task_child_executes_begun_attempt_with_zero_database_connection() {
    let (task_id, begun_at) = (
        Uuid::new_v4(),
        Utc.with_ymd_and_hms(2026, 12, 8, 12, 0, 0).unwrap(),
    );
    let (parent, child_end) = UnixStream::pair().expect("a socket pair");
    let child_fd = child_end.as_raw_fd();
    let mut command = std::process::Command::new(std::env::current_exe().expect("the test binary"));
    let _command = command
        .args(["--exact", PROBE_TEST, "--nocapture", "--test-threads=1"])
        .env(PROBE_ENV, "child-host-zero-db")
        .env(PROBE_SOCKET_FD_ENV, child_fd.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    // SAFETY: fcntl clears FD_CLOEXEC on the inherited socket descriptor.
    unsafe {
        let _command = command.pre_exec(move || match libc::fcntl(child_fd, libc::F_SETFD, 0) {
            -1 => Err(std::io::Error::last_os_error()),
            _ => Ok(()),
        });
    }
    let mut process = command.spawn().expect("the probe process runs");
    drop(child_end);
    write_parent_frame(&parent, &ParentFrame::Init(probe_init()));
    until_ready(&parent);
    write_parent_frame(
        &parent,
        &ParentFrame::Run {
            run: cancel_run_frame(task_id, begun_at),
            run_lease: RunLease::NotEnforced,
        },
    );
    let mut reader = FrameReader::new();
    let mut stream = &parent;
    let raw = read_frame(&mut stream, &mut reader).expect("child sends result frame");
    let frame = decode_child_frame(&raw.meta, raw.body).expect("result frame decodes");
    match frame {
        ChildFrame::Result(result) => {
            assert_eq!(result.task_id, task_id);
            assert_eq!(
                result.started_at,
                AttemptStart::Reported {
                    started_at: begun_at
                }
            );
            match result.end {
                RunEnd::Result(envelope) => {
                    assert_eq!(
                        envelope.to_envelope_text(),
                        r#"{"__h_task_result__":true,"ok":1,"err":null}"#
                    );
                }
                other => panic!("expected result envelope, got {other:?}"),
            }
        }
        other => panic!("expected Result frame, got {other:?}"),
    }
    write_parent_frame(&parent, &ParentFrame::Stop);
    let code = exit_code_within(&mut process, PROBE_WAIT);
    drop(parent);
    assert_eq!(code, Some(0));
}

/// An async body that returns at once.
struct ReturnsAsync;

impl AsyncTaskFn for ReturnsAsync {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move { returns_one() })
    }
}

/// A blocking body that returns at once.
struct ReturnsBlocking;

impl BlockingTaskFn for ReturnsBlocking {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        returns_one()
    }
}

/// The shared serve loop of a count test.
#[derive(Debug, Clone, Copy)]
enum SharedLoop {
    Async,
    Thread,
}

/// The runs that `held` counts when the end of the run comes out of
/// `child`.
async fn held_at_the_end_frame(child: &mut ChildFrames, held: &HeldRuns) -> usize {
    for _ in 0..MAX_CHILD_FRAMES {
        match child.next().await {
            ChildFrame::SharedResult(_) => return held.count(),
            _other => {}
        }
    }
    panic!("the serve loop sent {MAX_CHILD_FRAMES} frames and no end of the run");
}

/// A run of the shared serve loop `kind` counts until its end is queued:
/// when the end frame comes out, the count is back at zero.
async fn a_shared_run_that_ended_is_no_longer_held(kind: SharedLoop) {
    let (task_id, begun_at) = begun_attempt();
    let (task, work) = match kind {
        SharedLoop::Async => (async_task(ReturnsAsync), async_work(LONG_TIMEOUT_MICROS)),
        SharedLoop::Thread => (
            blocking_task(ReturnsBlocking),
            thread_work(LONG_TIMEOUT_MICROS),
        ),
    };
    let (context, mut child) = context_with(task);
    let held = context.held_runs.clone();
    let run = RunRef {
        dispatch: dispatch(1),
        task_id,
    };
    let (parent, mut frames) = tokio::sync::mpsc::channel(PROBE_FRAME_BOUND);
    let serve = async {
        match kind {
            SharedLoop::Async => {
                let watch = PollWatch::without_thread(Instant::now());
                serve_shared_async(context, watch, &mut frames, PROBE_SEATS).await
            }
            SharedLoop::Thread => {
                serve_shared_thread(
                    context,
                    &mut frames,
                    PROBE_SEATS,
                    seat_threads_for_test(PROBE_SEATS),
                )
                .await
            }
        }
    };
    let script = async {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: lease_micros(LONG_LEASE_MICROS),
            })
            .await
            .expect("the serve loop reads");
        let held_at_end = held_at_the_end_frame(&mut child, &held).await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        held_at_end
    };
    let (end, held_at_end) = tokio::join!(serve, script);
    assert_eq!(held_at_end, 0, "{kind:?}: the ended run is still counted");
    assert_eq!(end, TaskServeEnd::Stopped, "{kind:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_of_the_shared_async_serve_loop_counts_until_its_end() {
    a_shared_run_that_ended_is_no_longer_held(SharedLoop::Async).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_of_the_shared_thread_serve_loop_counts_until_its_end() {
    a_shared_run_that_ended_is_no_longer_held(SharedLoop::Thread).await;
}

/// The watch reads the lease often enough that its exit comes within a few
/// ticks of the end, well inside the margin to the reaper.
#[test]
fn the_watch_tick_is_a_small_part_of_the_shortest_window() {
    let shortest_window = Duration::from_micros(
        perennial_core_model::core::config::recovery::SELF_STOP_AFTER_MIN_MICROS,
    );
    assert!(
        LEASE_WATCH_TICK * 10 <= shortest_window,
        "{shortest_window:?}"
    );
}

/// The time budget of the exit: the watch tick and the wait for the log of
/// the cause take at most half of the minimum liveness margin.
#[test]
fn the_watch_tick_and_the_log_leave_half_of_the_kill_margin_for_delivery_and_exit() {
    assert!(
        (LEASE_WATCH_TICK + LEASE_END_LOG_BOUND) * 2
            <= Duration::from_micros(
                perennial_core_model::core::config::recovery::LIVENESS_MARGIN_MIN_MICROS
            ),
        "{LEASE_WATCH_TICK:?} + {LEASE_END_LOG_BOUND:?}",
    );
}
