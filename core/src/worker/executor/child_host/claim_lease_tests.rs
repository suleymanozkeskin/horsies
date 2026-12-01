//! The claim lease of a task child: the verdict of the watch, the clock
//! that the control thread fills, and, in probe processes, the exit with
//! the claim-lease code at the end of a lease that no renewal moved.

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::claim_lease::{
    lease_verdict, start_lease_watch, ClaimLeaseClock, HeldRuns, LeaseState, LeaseVerdict,
    LEASE_WATCH_TICK,
};
use super::link::{start_control_thread, LeaseIntake};
use crate::broker::OrphanSelfHeal;
use crate::events::{AttemptNumber, MaxRetries, QueueName, RunTrace};
use crate::process_exit::{ExitDrain, ProcessExit};
use crate::worker::executor::protocol::{
    encode_parent_frame, ClaimLease, ClaimLeaseMs, FrameReader, IsolatedWork, ParentFrame,
    RunFrame, TaskInputText, CLAIM_LEASE_ENDED_EXIT_CODE,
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
const PROBE_TEST: &str = "worker::executor::child_host::claim_lease_tests::claim_lease_probe";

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
    start_lease_watch(clock.clone(), held, exit.clone()).expect("the lease watch starts");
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
#[test]
fn claim_lease_probe() {
    let Some(case) = std::env::var_os(PROBE_ENV) else {
        return;
    };
    let _alive = match case.to_str() {
        Some("lease-ends") => {
            let child = start_probe_child(1);
            write_parent_frame(
                &child.parent,
                &ParentFrame::ClaimLease(lease_ms(SHORT_LEASE_MS)),
            );
            child
        }
        Some("run-frame-lease") => {
            let child = start_probe_child(1);
            write_parent_frame(&child.parent, &run_frame(lease_ms(SHORT_LEASE_MS)));
            child
        }
        Some("lease-renewed") => {
            let child = start_probe_child(1);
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
            write_parent_frame(&child.parent, &ParentFrame::ClaimLease(lease_ms(1)));
            std::thread::sleep(NO_EXIT_WAIT);
            std::process::exit(PROBE_LIVED_EXIT_CODE);
        }
        Some("not-enforced") => {
            let child = start_probe_child(1);
            write_parent_frame(
                &child.parent,
                &ParentFrame::ClaimLease(ClaimLease::NotEnforced),
            );
            std::thread::sleep(NO_EXIT_WAIT);
            std::process::exit(PROBE_LIVED_EXIT_CODE);
        }
        other => panic!("unknown probe case {other:?}"),
    };
    std::thread::sleep(PROBE_WAIT);
    panic!("the lease watch did not end the process");
}

/// The exit code of the probe `case` and how long the probe ran.
fn probe(case: &str) -> (Option<i32>, Duration) {
    let started = Instant::now();
    let status = std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", PROBE_TEST, "--nocapture", "--test-threads=1"])
        .env(PROBE_ENV, case)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("the probe process runs");
    (status.code(), started.elapsed())
}

/// A missed renewal: the child that holds a run ends itself at the end of
/// its lease with the claim-lease exit code.
#[test]
fn a_child_whose_lease_ends_while_it_holds_a_run_exits_with_the_lease_code() {
    let (code, ran) = probe("lease-ends");
    assert_eq!(code, Some(CLAIM_LEASE_ENDED_EXIT_CODE));
    assert_eq!(CLAIM_LEASE_ENDED_EXIT_CODE, 83);
    assert!(ran >= Duration::from_millis(SHORT_LEASE_MS), "{ran:?}");
}

/// The run frame brings the first lease: a parent that sends no renewal
/// after the run frame still has its child end at that lease.
#[test]
fn the_lease_of_the_run_frame_ends_the_child_with_no_renewal() {
    let (code, ran) = probe("run-frame-lease");
    assert_eq!(code, Some(CLAIM_LEASE_ENDED_EXIT_CODE));
    assert!(ran >= Duration::from_millis(SHORT_LEASE_MS), "{ran:?}");
}

/// Renewals keep the child running past many lease lengths; once they stop,
/// the child ends at the end of the last lease. The last renewal goes out
/// at most one renewal step before the renewals stop.
#[test]
fn renewals_keep_the_child_running_until_they_stop() {
    let (code, ran) = probe("lease-renewed");
    assert_eq!(code, Some(CLAIM_LEASE_ENDED_EXIT_CODE));
    let last_renewal_end = RENEW_FOR - RENEW_EVERY + Duration::from_millis(SHORT_LEASE_MS);
    assert!(
        ran >= last_renewal_end,
        "the child ended before its last renewal ended: {ran:?}",
    );
}

#[test]
fn a_child_with_no_run_lives_past_its_lease() {
    assert_eq!(probe("no-run").0, Some(PROBE_LIVED_EXIT_CODE));
}

#[test]
fn a_child_whose_lease_is_not_enforced_lives_on() {
    assert_eq!(probe("not-enforced").0, Some(PROBE_LIVED_EXIT_CODE));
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
