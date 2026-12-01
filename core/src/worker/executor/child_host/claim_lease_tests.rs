//! The claim lease of a task child: the verdict of the watch, the clock
//! that the control thread fills, the count of the runs of the shared serve
//! loops, and, in probe processes, the exit with the claim-lease code at
//! the end of a lease that no renewal moved, also when the log of the cause
//! cannot be written, and through the real child host.

use std::future::Future;
use std::io::{BufRead, Write};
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
    async_task, async_work, blocking_task, context_with, dispatch, returns_one,
    run_frame as cancel_run_frame, shared_run_frame, thread_work, ChildFrames, LONG_TIMEOUT_MS,
    TASK_NAME,
};
use super::claim_lease::{
    lease_end_line, lease_verdict, start_lease_watch, ClaimLeaseClock, HeldRuns, LeaseEndLog,
    LeaseState, LeaseVerdict, LEASE_END_LOG_BOUND, LEASE_WATCH_TICK,
};
use super::host::{run_child_host, ChildApp, ChildLogSetup, ChildStartHook};
use super::host_core::HostCoreWatch;
use super::host_link::{start_host_frame_link, HostLinkItem};
use super::host_link_tests::{init_bytes, ISOLATED_KIND};
use super::link::{read_frame, start_control_thread, LeaseIntake};
use super::seats::{
    serve_isolated, serve_shared_async, serve_shared_thread, PollWatch, TaskServeEnd,
};
use super::start_tests::{remove_task, seed_claimed};
use crate::broker::OrphanSelfHeal;
use crate::core::registry::task::TaskRegistry;
use crate::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};
use crate::events::{AttemptNumber, MaxRetries, QueueName, RunTrace};
use crate::process_exit::{ExitDrain, ProcessExit};
use crate::test_support::migrated_pool;
use crate::test_support::sql::TestPool;
use crate::worker::executor::protocol::{
    decode_child_frame, encode_parent_frame, ChildConnection, ChildFrame, ChildKind, ChildLogLevel,
    ChildPool, ChildProgram, ClaimLease, ClaimLeaseMs, DatabaseUrl, FrameReader, InitFrame,
    IsolatedChild, IsolatedWork, ParentFrame, PoolMaxSize, PoolMinSize, ProcessId, RunFrame,
    RunRef, TaskInputText, TaskSendPool, CLAIM_LEASE_ENDED_EXIT_CODE,
};

/// The lease of the probes that must end: short, and many watch ticks long.
const SHORT_LEASE_MS: u64 = 300;
/// How often the renewing probe renews, and for how long.
const RENEW_EVERY: Duration = Duration::from_millis(100);
const RENEW_FOR: Duration = Duration::from_millis(1_200);
/// How long the probes that must not end wait before they exit 0.
const NO_EXIT_WAIT: Duration = Duration::from_secs(1);
/// The exit code of a probe that waited and was not ended by the watch.
const PROBE_LIVED_EXIT_CODE: i32 = 0;
/// The longest run of a probe.
const PROBE_WAIT: Duration = Duration::from_secs(20);
const PROBE_ENV: &str = "HORSIES_TEST_CLAIM_LEASE_PROBE";
/// The test database, the task and the claim generation of a serve probe.
const PROBE_URL_ENV: &str = "HORSIES_TEST_CLAIM_LEASE_PROBE_URL";
const PROBE_TASK_ID_ENV: &str = "HORSIES_TEST_CLAIM_LEASE_PROBE_TASK_ID";
const PROBE_CLAIMED_AT_ENV: &str = "HORSIES_TEST_CLAIM_LEASE_PROBE_CLAIMED_AT";
/// The text a probe prints right before it sends the lease that must end
/// it; the test counts the probe's time from the line that holds it (the
/// test harness writes the name of the test at the start of that line).
const LEASE_SENT_MARKER: &str = "claim-lease-probe: lease sent";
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
const PROBE_TEST: &str = "worker::executor::child_host::claim_lease_tests::claim_lease_probe";
/// The descriptor number of the child's socket in the `child-host` probe.
const PROBE_SOCKET_FD_ENV: &str = "HORSIES_TEST_CLAIM_LEASE_PROBE_SOCKET_FD";
/// The most child frames a test reads before the frame it waits for.
const MAX_CHILD_FRAMES: usize = 64;
/// The time between two checks of a probe process that may have ended.
const PROBE_POLL_INTERVAL: Duration = Duration::from_millis(5);
/// A lease far past every test: the run frames of the count tests.
const LONG_LEASE_MS: u64 = 600_000;

fn lease_ms(milliseconds: u64) -> ClaimLease {
    ClaimLease::Until {
        remaining_ms: ClaimLeaseMs::new(milliseconds).unwrap(),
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
    let clock = ClaimLeaseClock::new();
    assert_eq!(clock.read(), LeaseState::NoneReceived);
    let received = Instant::now();
    clock.receive(lease_ms(1_000), received);
    assert_eq!(
        clock.read(),
        LeaseState::EndsAt(received + Duration::from_millis(1_000))
    );
    let renewed = received + Duration::from_millis(500);
    clock.receive(lease_ms(200), renewed);
    assert_eq!(
        clock.read(),
        LeaseState::EndsAt(renewed + Duration::from_millis(200)),
        "a shorter newer lease replaces a longer older one",
    );
    clock.receive(ClaimLease::NotEnforced, renewed);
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

fn run_frame(claim_lease: ClaimLease) -> ParentFrame {
    ParentFrame::Run {
        run: RunFrame {
            task_id: Uuid::from_u128(7),
            task_name: "app.tasks.leased".to_owned(),
            queue_name: QueueName::cut("default"),
            attempt: AttemptNumber::SMALLEST,
            max_retries: MaxRetries::SMALLEST,
            worker_id: "worker-1".to_owned(),
            claimed_at: Utc.with_ymd_and_hms(2026, 12, 1, 9, 30, 0).unwrap(),
            orphan_self_heal: OrphanSelfHeal::Off,
            work: IsolatedWork::Run,
            trace: RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        claim_lease,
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
/// on; it records a `claim_lease` frame and does not hand it on, so the
/// next frame the serve loop gets is the one after it.
#[test]
fn the_control_thread_records_each_lease_and_keeps_renewals_from_the_serve_loop() {
    let (ours, theirs) = pair_with_parent_end_kept();
    let clock = ClaimLeaseClock::new();
    let mut frames = start_control_thread(
        ours,
        FrameReader::new(),
        4,
        ProcessExit::Standard,
        LeaseIntake::Record(clock.clone()),
    )
    .expect("the control thread starts");

    let before_run = Instant::now();
    write_parent_frame(&theirs, &run_frame(lease_ms(60_000)));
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

    write_parent_frame(&theirs, &ParentFrame::ClaimLease(ClaimLease::NotEnforced));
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
    )
    .expect("the control thread starts");
    write_parent_frame(&theirs, &ParentFrame::ClaimLease(lease_ms(5)));
    assert_eq!(
        frames.blocking_recv(),
        Some(ParentFrame::ClaimLease(lease_ms(5)))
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
    _runs: Vec<super::claim_lease::HeldRun>,
}

/// Start a control thread that records leases, and the lease watch with
/// `runs` runs held, both with the immediate exit.
fn start_probe_child(runs: usize) -> ProbeChild {
    let exit = ProcessExit::Immediate(ExitDrain::OutputOnly);
    let (ours, parent) = UnixStream::pair().unwrap();
    let clock = ClaimLeaseClock::new();
    let held = HeldRuns::default();
    let runs = (0..runs).map(|_| held.hold_one()).collect();
    start_lease_watch(clock.clone(), held, LeaseEndLog::Tracing).expect("the lease watch starts");
    let frames = start_control_thread(
        ours,
        FrameReader::new(),
        4,
        exit,
        LeaseIntake::Record(clock),
    )
    .expect("the control thread starts");
    ProbeChild {
        parent,
        _frames: frames,
        _runs: runs,
    }
}

/// Print [`LEASE_SENT_MARKER`]: the probe sends the lease that must end it
/// right after, so the time the test counts from the line is no longer
/// than the time from the receipt.
fn mark_lease_sent() {
    println!("{LEASE_SENT_MARKER}");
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
    fn execute(&self, _args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            tokio::time::sleep(BODY_SLEEP).await;
            returns_one()
        })
    }
}

/// A blocking body that sleeps past every bound of the probes.
struct SleepsBlocking;

impl BlockingTaskFn for SleepsBlocking {
    fn execute(&self, _args: &[u8]) -> RawTaskResult {
        std::thread::sleep(BODY_SLEEP);
        returns_one()
    }
}

/// The claimed row that a serve probe runs: the test database, the task and
/// its claim generation, from the probe's environment.
struct ProbeRow {
    url: String,
    task_id: Uuid,
    claimed_at: DateTime<Utc>,
}

fn probe_row() -> ProbeRow {
    let read = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is set"));
    ProbeRow {
        url: read(PROBE_URL_ENV),
        task_id: read(PROBE_TASK_ID_ENV).parse().expect("a task id"),
        claimed_at: DateTime::parse_from_rfc3339(&read(PROBE_CLAIMED_AT_ENV))
            .expect("a claim generation")
            .with_timezone(&Utc),
    }
}

/// The run frame of `row` for `kind`, with the lease of [`SHORT_LEASE_MS`].
fn serve_run_frame(kind: ServeKind, row: &ProbeRow) -> ParentFrame {
    let claim_lease = lease_ms(SHORT_LEASE_MS);
    let run = RunRef {
        dispatch: dispatch(1),
        task_id: row.task_id,
    };
    match kind {
        ServeKind::Isolated => ParentFrame::Run {
            run: cancel_run_frame(row.task_id, row.claimed_at),
            claim_lease,
        },
        ServeKind::SharedAsync => ParentFrame::SharedRun {
            run: shared_run_frame(run, row.claimed_at, async_work(LONG_TIMEOUT_MS)),
            claim_lease,
        },
        ServeKind::SharedThread => ParentFrame::SharedRun {
            run: shared_run_frame(run, row.claimed_at, thread_work(LONG_TIMEOUT_MS)),
            claim_lease,
        },
    }
}

/// The body of a serve probe: the real serve loop of `kind` takes the run
/// frame of the claimed row through the real control thread, with the
/// lease watch on the runs that the serve loop holds. No renewal follows,
/// so the watch ends the probe at the end of the lease.
fn serve_probe(kind: ServeKind) {
    let row = probe_row();
    start_probe_timeout();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(PROBE_RUNTIME_THREADS)
        .enable_all()
        .build()
        .expect("the probe runtime starts");
    runtime.block_on(async move {
        let pool = TestPool::connect(&row.url)
            .await
            .expect("the probe reaches the test database");
        let task = match kind {
            ServeKind::Isolated | ServeKind::SharedAsync => async_task(SleepsAsync),
            ServeKind::SharedThread => blocking_task(SleepsBlocking),
        };
        let (context, _child_frames) = context_with(&pool, task);
        let exit = ProcessExit::Immediate(ExitDrain::OutputOnly);
        let (ours, parent) = UnixStream::pair().unwrap();
        let clock = ClaimLeaseClock::new();
        start_lease_watch(
            clock.clone(),
            context.held_runs.clone(),
            LeaseEndLog::Tracing,
        )
        .expect("the lease watch starts");
        let mut frames = start_control_thread(
            ours,
            FrameReader::new(),
            PROBE_FRAME_BOUND,
            exit,
            LeaseIntake::Record(clock),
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
            ServeKind::SharedThread => serve_shared_thread(context, &mut frames, PROBE_SEATS).await,
        };
        drop(parent);
        panic!("the serve loop ended with {end:?} before the lease watch ended the probe");
    });
}

/// The standard error of the `host-link` probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinkProbeStderr {
    /// As the test gave it.
    AsGiven,
    /// Filled first ([`fill_stderr_pipe`]): the line of the watch blocks.
    Full,
}

/// The body of the `host-link` probes: the link records the lease, the host
/// holds one run, and the watch of the link ends the process. With
/// [`LinkProbeStderr::Full`] the probe never writes to the standard error
/// itself: when the watch does not end it within [`PROBE_WAIT`], it exits
/// with [`PROBE_TIMED_OUT_EXIT_CODE`] at once.
fn host_link_probe(stderr: LinkProbeStderr) {
    match stderr {
        LinkProbeStderr::AsGiven => {}
        LinkProbeStderr::Full => fill_stderr_pipe(),
    }
    let (ours, parent) = UnixStream::pair().unwrap();
    let link = start_host_frame_link(ours).expect("the link starts");
    write_parent_bytes(&parent, &init_bytes(ISOLATED_KIND));
    match link.next_item() {
        HostLinkItem::Frame(frame) => assert!(matches!(*frame, ParentFrame::Init(_))),
        other => panic!("expected the init frame, got {other:?}"),
    }
    link.start_lease_watch().expect("the lease watch starts");
    link.begin_run();
    mark_lease_sent();
    write_parent_frame(&parent, &ParentFrame::ClaimLease(lease_ms(SHORT_LEASE_MS)));
    std::thread::sleep(PROBE_WAIT);
    match stderr {
        LinkProbeStderr::AsGiven => {
            drop(parent);
            panic!("the watch of the link did not end the process");
        }
        // SAFETY: `_exit` takes an int and ends the process; no stream is
        // written, so a full standard error cannot hold it.
        LinkProbeStderr::Full => unsafe { libc::_exit(PROBE_TIMED_OUT_EXIT_CODE) },
    }
}

fn write_parent_bytes(mut parent: &UnixStream, bytes: &[u8]) {
    parent.write_all(bytes).expect("the parent side writes");
}

/// The body of the `child-host` probe: the real child host serves on the
/// socket of [`PROBE_SOCKET_FD_ENV`], with the test process as its worker
/// parent, and one task of [`TASK_NAME`] whose body sleeps past every
/// bound. It returns only when the child host returned.
fn child_host_probe() {
    let fd = std::env::var(PROBE_SOCKET_FD_ENV)
        .expect("the socket descriptor is set")
        .parse()
        .expect("a descriptor number");
    // SAFETY: getppid takes no argument.
    let parent_pid = u32::try_from(unsafe { libc::getppid() }).expect("a parent pid");
    let mut registry = TaskRegistry::new();
    registry
        .register(TASK_NAME, async_task(SleepsAsync))
        .expect("one task registers");
    let app = ChildApp {
        registry: Arc::new(registry),
        hostname: "claim-lease-probe".to_owned(),
        start_hook: ChildStartHook::NoHook,
        producer_manifest: super::producer::test_producer_manifest(),
        log_setup: ChildLogSetup::NoSetup,
        family: crate::ClientFamily::Rust,
        body_scope: super::BodyScope::NoScope,
        handler_child: super::HandlerChildApp::without_handlers(),
        event_loop: super::EventLoopWatch::RuntimeOnly,
        exit: ProcessExit::Immediate(ExitDrain::OutputOnly),
        host_core: HostCoreWatch::NoHostCore,
    };
    let args = ChildArgs {
        socket_fd: fd,
        worker_pid: ProcessId::new(parent_pid).expect("a parent pid in bounds"),
    };
    let end = run_child_host(app, args);
    panic!("the child host returned {end:?} before the lease watch ended the probe");
}

/// The init frame of an isolated Rust child on the test database `url`.
fn probe_init(url: &str) -> InitFrame {
    InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database_url: DatabaseUrl::new(url.to_owned()),
        connection: ChildConnection::default(),
        process_name: "horsies-child".to_owned(),
        child_kind: ChildKind::Isolated(IsolatedChild {
            pool: ChildPool {
                min_size: PoolMinSize::new(0).expect("a min_size"),
                max_size: PoolMaxSize::new(1).expect("a max_size"),
                check: true,
            },
            task_send_pool: TaskSendPool::new(1).expect("a task send pool"),
        }),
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
/// [`SHORT_LEASE_MS`] and no renewal. The time counts from that send.
fn run_child_host_probe(url: &str, task_id: Uuid, claimed_at: DateTime<Utc>) -> ProbeRun {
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
    write_parent_frame(&parent, &ParentFrame::Init(probe_init(url)));
    until_ready(&parent);
    let sent = Instant::now();
    write_parent_frame(
        &parent,
        &ParentFrame::Run {
            run: cancel_run_frame(task_id, claimed_at),
            claim_lease: lease_ms(SHORT_LEASE_MS),
        },
    );
    let code = exit_code_within(&mut process, PROBE_WAIT);
    let after_lease_sent = sent.elapsed();
    drop(parent);
    ProbeRun {
        code,
        after_lease_sent,
    }
}

/// How a run of the real child host ended: the child frames it sent after
/// its ready frame, at most [`MAX_CHILD_FRAMES`], and its exit code.
pub(super) struct ChildHostEnd {
    pub(super) frames: Vec<ChildFrame>,
    pub(super) code: Option<i32>,
}

/// Run the `child-host` probe as the worker parent of the real child host:
/// the init frame on the test database `url`, the wait for the ready frame,
/// then the run frame of the claimed row `task_id` with no claim lease.
/// Reads the child frames until the child closes its socket, then waits for
/// its exit, each within [`PROBE_WAIT`]; a probe still running then is
/// killed and has no exit code.
pub(super) fn run_child_host_to_its_end(
    url: &str,
    task_id: Uuid,
    claimed_at: DateTime<Utc>,
) -> ChildHostEnd {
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
    // SAFETY: as in `run_child_host_probe`: fcntl only, in the forked child
    // before exec, on a descriptor it inherited.
    unsafe {
        let _command = command.pre_exec(move || match libc::fcntl(child_fd, libc::F_SETFD, 0) {
            -1 => Err(std::io::Error::last_os_error()),
            _ => Ok(()),
        });
    }
    let mut process = command.spawn().expect("the probe process runs");
    drop(child_end);
    write_parent_frame(&parent, &ParentFrame::Init(probe_init(url)));
    until_ready(&parent);
    write_parent_frame(
        &parent,
        &ParentFrame::Run {
            run: cancel_run_frame(task_id, claimed_at),
            claim_lease: ClaimLease::NotEnforced,
        },
    );
    let mut reader = FrameReader::new();
    let mut stream = &parent;
    let mut frames = Vec::new();
    for _ in 0..MAX_CHILD_FRAMES {
        let Ok(raw) = read_frame(&mut stream, &mut reader) else {
            break;
        };
        match decode_child_frame(&raw.meta, raw.body) {
            Ok(frame) => frames.push(frame),
            Err(refusal) => panic!("the child host sent a frame that does not decode: {refusal}"),
        }
    }
    let code = exit_code_within(&mut process, PROBE_WAIT);
    drop(parent);
    ChildHostEnd { frames, code }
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
    let child = start_probe_child(1);
    mark_lease_sent();
    write_parent_frame(
        &child.parent,
        &ParentFrame::ClaimLease(lease_ms(SHORT_LEASE_MS)),
    );
    std::thread::sleep(PROBE_WAIT);
    // SAFETY: `_exit` takes an int and ends the process; no stream is
    // written, so a full standard error cannot hold it.
    unsafe { libc::_exit(PROBE_TIMED_OUT_EXIT_CODE) }
}

/// The body of the probe processes. Without the variable it returns at
/// once.
///
/// - `lease-ends`: one run held; one `claim_lease` frame of
///   [`SHORT_LEASE_MS`]; no renewal.
/// - `run-frame-lease`: one run held; the run frame brings the lease of
///   [`SHORT_LEASE_MS`]; no renewal.
/// - `lease-renewed`: one run held; a renewal of [`SHORT_LEASE_MS`] every
///   [`RENEW_EVERY`] for [`RENEW_FOR`], then none.
/// - `no-run`: no run held; a lease of 1 ms; the probe exits 0 after
///   [`NO_EXIT_WAIT`].
/// - `not-enforced`: one run held; the lease is not enforced; the probe
///   exits 0 after [`NO_EXIT_WAIT`].
/// - `host-link`: the frame link of a host that reads its own frames, after
///   the init frame of a task child, with one run begun and the watch
///   started; one `claim_lease` frame of [`SHORT_LEASE_MS`]; no renewal.
/// - `host-link-stderr-full`: as `host-link`, with a standard error that is
///   a full pipe: the line of the watch blocks.
/// - `lease-ends-stderr-full`: as `lease-ends`, with a log that writes each
///   error to the standard error with a blocking write, and a standard
///   error that is a full pipe ([`stderr_full_probe`]).
/// - `serve-isolated`, `serve-shared-async`, `serve-shared-thread`: the
///   serve loop of that kind holds the run ([`serve_probe`]).
/// - `child-host`: the real child host (`run_child_host`) on the socket
///   that the test passes; the test is its parent ([`child_host_probe`]).
#[test]
fn claim_lease_probe() {
    let Some(case) = std::env::var_os(PROBE_ENV) else {
        return;
    };
    let _alive = match case.to_str() {
        Some("lease-ends") => {
            let child = start_probe_child(1);
            mark_lease_sent();
            write_parent_frame(
                &child.parent,
                &ParentFrame::ClaimLease(lease_ms(SHORT_LEASE_MS)),
            );
            child
        }
        Some("run-frame-lease") => {
            let child = start_probe_child(1);
            mark_lease_sent();
            write_parent_frame(&child.parent, &run_frame(lease_ms(SHORT_LEASE_MS)));
            child
        }
        Some("lease-renewed") => {
            let child = start_probe_child(1);
            mark_lease_sent();
            let until = Instant::now() + RENEW_FOR;
            while Instant::now() < until {
                write_parent_frame(
                    &child.parent,
                    &ParentFrame::ClaimLease(lease_ms(SHORT_LEASE_MS)),
                );
                std::thread::sleep(RENEW_EVERY);
            }
            child
        }
        Some("no-run") => {
            let child = start_probe_child(0);
            mark_lease_sent();
            write_parent_frame(&child.parent, &ParentFrame::ClaimLease(lease_ms(1)));
            std::thread::sleep(NO_EXIT_WAIT);
            std::process::exit(PROBE_LIVED_EXIT_CODE);
        }
        Some("not-enforced") => {
            let child = start_probe_child(1);
            mark_lease_sent();
            write_parent_frame(
                &child.parent,
                &ParentFrame::ClaimLease(ClaimLease::NotEnforced),
            );
            std::thread::sleep(NO_EXIT_WAIT);
            std::process::exit(PROBE_LIVED_EXIT_CODE);
        }
        Some("host-link") => return host_link_probe(LinkProbeStderr::AsGiven),
        Some("host-link-stderr-full") => return host_link_probe(LinkProbeStderr::Full),
        Some("lease-ends-stderr-full") => return stderr_full_probe(),
        Some("child-host") => return child_host_probe(),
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
}

/// The standard error of a probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeStderr {
    /// Written to the null device.
    Discarded,
    /// A pipe that the test holds open and never reads.
    UnreadPipe,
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
            ProbeStderr::UnreadPipe => std::process::Stdio::piped(),
        });
    for (name, value) in env {
        let _command = command.env(name, value);
    }
    let mut process = command.spawn().expect("the probe process runs");
    // Held open, never read, until the probe ended.
    let _unread_stderr = process.stderr.take();
    let stdout = process.stdout.take().expect("the probe's output is piped");
    let mut lines = std::io::BufReader::new(stdout).lines();
    let mut sent = None;
    for _ in 0..MAX_PROBE_LINES {
        match lines.next() {
            Some(Ok(line)) if line.contains(LEASE_SENT_MARKER) => {
                sent = Some(Instant::now());
                break;
            }
            Some(Ok(_other_line)) => {}
            Some(Err(error)) => panic!("cannot read the output of the probe {case}: {error}"),
            None => break,
        }
    }
    let Some(sent) = sent else {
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
    let after_lease_sent = sent.elapsed();
    let _drained = drain.join();
    ProbeRun {
        code: status.code(),
        after_lease_sent,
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

/// The line that the watch of a host frame link writes is one write to a
/// pipe for every value: it is never cut in the middle.
#[test]
fn the_lease_end_line_is_shorter_than_one_atomic_pipe_write() {
    let longest = lease_end_line(u32::MAX, usize::MAX, u64::MAX);
    assert!(longest.len() < POSIX_PIPE_BUF, "{} bytes", longest.len());
    assert!(longest.ends_with('\n'));
    assert!(
        lease_end_line(7, 2, 40).starts_with("horsies child 7: the claim lease ended 40 ms ago")
    );
}

/// The longest time from the end of a lease to the exit of the child that
/// the tests accept: the stated budget of the exit, the kill margin that
/// separates the parent's fail-closed window from the reaper.
fn exit_slack() -> Duration {
    crate::worker::runner_beats::FAIL_CLOSED_KILL_MARGIN
}

/// The probe ended with the claim-lease code, no earlier than `lease_end`
/// after its lease was sent and at most [`exit_slack`] after it.
fn assert_ended_at_lease(case: &str, run: &ProbeRun, lease_end: Duration) {
    assert_eq!(run.code, Some(CLAIM_LEASE_ENDED_EXIT_CODE), "{case}");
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
/// its lease with the claim-lease exit code, within a few watch ticks.
#[test]
fn a_child_whose_lease_ends_while_it_holds_a_run_exits_with_the_lease_code() {
    assert_eq!(CLAIM_LEASE_ENDED_EXIT_CODE, 83);
    assert_ended_at_lease(
        "lease-ends",
        &probe("lease-ends"),
        Duration::from_millis(SHORT_LEASE_MS),
    );
}

/// The run frame brings the first lease: a parent that sends no renewal
/// after the run frame still has its child end at that lease.
#[test]
fn the_lease_of_the_run_frame_ends_the_child_with_no_renewal() {
    assert_ended_at_lease(
        "run-frame-lease",
        &probe("run-frame-lease"),
        Duration::from_millis(SHORT_LEASE_MS),
    );
}

/// Renewals keep the child running past many lease lengths; once they stop,
/// the child ends at the end of the last lease. The last renewal goes out
/// at most one renewal step before the renewals stop.
#[test]
fn renewals_keep_the_child_running_until_they_stop() {
    let run = probe("lease-renewed");
    assert_eq!(run.code, Some(CLAIM_LEASE_ENDED_EXIT_CODE));
    let short_lease = Duration::from_millis(SHORT_LEASE_MS);
    let earliest = RENEW_FOR - RENEW_EVERY + short_lease;
    let latest = RENEW_FOR + short_lease + exit_slack();
    assert!(
        run.after_lease_sent >= earliest && run.after_lease_sent <= latest,
        "the child ended {:?} after the first renewal, outside {earliest:?}..={latest:?}",
        run.after_lease_sent,
    );
}

/// The frame link of a host that reads its own frames: its watch ends the
/// process at the end of the lease that the link recorded, within the
/// budget.
#[test]
fn the_watch_of_a_host_frame_link_ends_the_child_at_its_lease() {
    assert_ended_at_lease(
        "host-link",
        &probe("host-link"),
        Duration::from_millis(SHORT_LEASE_MS),
    );
}

/// The line of the watch of a host frame link blocks (the standard error is
/// a full pipe): the child still ends at its lease, within the budget.
#[test]
fn the_watch_of_a_host_frame_link_exits_at_its_lease_when_its_line_blocks() {
    assert_ended_at_lease(
        "host-link-stderr-full",
        &probe_with_stderr("host-link-stderr-full", &[], ProbeStderr::UnreadPipe),
        Duration::from_millis(SHORT_LEASE_MS),
    );
}

/// The log of the cause blocks (the log writes to a standard error that is
/// a full pipe): the child still ends at its lease, within the budget.
#[test]
fn a_child_whose_log_blocks_still_exits_at_its_lease() {
    assert_ended_at_lease(
        "lease-ends-stderr-full",
        &probe_with_stderr("lease-ends-stderr-full", &[], ProbeStderr::UnreadPipe),
        Duration::from_millis(SHORT_LEASE_MS),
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
    let pool = migrated_pool().await;
    let (task_id, claimed_at) = seed_claimed(&pool, false).await;
    let env = [
        (PROBE_URL_ENV, pool.url().to_owned()),
        (PROBE_TASK_ID_ENV, task_id.to_string()),
        (
            PROBE_CLAIMED_AT_ENV,
            claimed_at.to_rfc3339_opts(SecondsFormat::Micros, true),
        ),
    ];
    let run = tokio::task::spawn_blocking(move || probe_with(kind.case(), &env))
        .await
        .expect("the probe runner does not panic");
    assert_ended_at_lease(kind.case(), &run, Duration::from_millis(SHORT_LEASE_MS));
    remove_task(&pool, task_id).await;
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
/// at the end of the lease of its run frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_child_host_counts_its_runs_for_its_lease_watch() {
    let pool = migrated_pool().await;
    let (task_id, claimed_at) = seed_claimed(&pool, false).await;
    let url = pool.url().to_owned();
    let run = tokio::task::spawn_blocking(move || run_child_host_probe(&url, task_id, claimed_at))
        .await
        .expect("the probe runner does not panic");
    assert_ended_at_lease("child-host", &run, Duration::from_millis(SHORT_LEASE_MS));
    remove_task(&pool, task_id).await;
}

/// An async body that returns at once.
struct ReturnsAsync;

impl AsyncTaskFn for ReturnsAsync {
    fn execute(&self, _args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move { returns_one() })
    }
}

/// A blocking body that returns at once.
struct ReturnsBlocking;

impl BlockingTaskFn for ReturnsBlocking {
    fn execute(&self, _args: &[u8]) -> RawTaskResult {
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
    let pool = migrated_pool().await;
    let (task_id, claimed_at) = seed_claimed(&pool, false).await;
    let (task, work) = match kind {
        SharedLoop::Async => (async_task(ReturnsAsync), async_work(LONG_TIMEOUT_MS)),
        SharedLoop::Thread => (blocking_task(ReturnsBlocking), thread_work(LONG_TIMEOUT_MS)),
    };
    let (context, mut child) = context_with(&pool, task);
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
            SharedLoop::Thread => serve_shared_thread(context, &mut frames, PROBE_SEATS).await,
        }
    };
    let script = async {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, claimed_at, work),
                claim_lease: lease_ms(LONG_LEASE_MS),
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
    remove_task(&pool, task_id).await;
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
    let shortest_window = Duration::from_millis(
        crate::core::config::recovery::fail_closed_threshold_floor_ms(1_000)
            / crate::core::config::recovery::FAIL_CLOSED_WINDOW_DIVISOR,
    );
    assert!(
        LEASE_WATCH_TICK * 10 <= shortest_window,
        "{shortest_window:?}"
    );
}

/// The time budget of the exit: the watch tick and the wait for the log of
/// the cause take at most half of the kill margin that separates the
/// parent's fail-closed window from the reaper, so the rest is left for the
/// delivery of the lease frame and the exit of the child.
#[test]
fn the_watch_tick_and_the_log_leave_half_of_the_kill_margin_for_delivery_and_exit() {
    assert!(
        (LEASE_WATCH_TICK + LEASE_END_LOG_BOUND) * 2
            <= crate::worker::runner_beats::FAIL_CLOSED_KILL_MARGIN,
        "{LEASE_WATCH_TICK:?} + {LEASE_END_LOG_BOUND:?}",
    );
}
