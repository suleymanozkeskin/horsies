//! The claim lease on the parent's side: the lease of a run frame, the rule
//! that the launch of the runner beats sets, and the renewal after each
//! confirmed pass, read on the other end of a socket pair.

use std::time::{Duration, Instant};

use chrono::Utc;
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::worker::executor::protocol::{
    decode_parent_frame, ClaimLease, ClaimLeaseMs, ParentFrame, HEADER_BYTES, MAX_CLAIM_LEASE_MS,
};
use crate::worker::executor::supervisor::channel::KillMark;
use crate::worker::executor::supervisor::{
    test_shared_writer, wait_for_exit, ChildExit, ExitState, ReapedExit, Spawner,
};

/// The fail-closed window of the tests.
const WINDOW: Duration = Duration::from_secs(25);
/// The longest wait for a renewal frame that must come.
const FRAME_WAIT: Duration = Duration::from_secs(10);
/// The wait for a renewal frame that must not come.
const NO_FRAME_PAUSE: Duration = Duration::from_millis(300);
/// The interval of the beats that the launch tests start; no pass runs in
/// those tests.
const LONG_INTERVAL: Duration = Duration::from_secs(600);
/// The confirmed passes of the test of a stalled and a healthy child.
const PASSES: usize = 3;
/// The time between two confirmed passes of that test.
const PASS_GAP: Duration = Duration::from_millis(100);
/// How long a test holds the line of a child before it lets the renewal
/// write.
const LINE_HOLD: Duration = Duration::from_millis(500);
/// The lease left at the start of the renewal in the test of a line held
/// past the lease.
const SHORT_LEASE_LEFT: Duration = Duration::from_millis(300);
/// The write bound of the renewals that must stall: far below
/// `FRAME_WRITE_BOUND`, so the test does not wait 30 s.
const SHORT_WRITE_BOUND: Duration = Duration::from_millis(200);
/// The longest wait for a renewal call that must end on its own bound.
const RENEWAL_WAIT: Duration = Duration::from_secs(10);
/// The frame write bound of the renewal in the stall test: far above the
/// time from the hold of the line to the start of the stall.
const STALL_WRITE_BOUND: Duration = Duration::from_millis(500);
/// The stall of the runtime of the worker in the stall test, in write
/// bounds: the bound passes well within the stall.
const STALL_IN_WRITE_BOUNDS: u32 = 4;
/// How long the stall test blocks every thread of the runtime of the worker.
const WORKER_STALL: Duration = STALL_WRITE_BOUND.saturating_mul(STALL_IN_WRITE_BOUNDS);
/// How often the stall test looks whether a renewal holds the line.
const LINE_POLL: Duration = Duration::from_millis(5);

fn lease_ms(milliseconds: u64) -> ClaimLease {
    ClaimLease::Until {
        remaining_ms: ClaimLeaseMs::new(milliseconds).unwrap(),
    }
}

/// The milliseconds of an `Until` lease.
fn remaining_ms(lease: ClaimLease) -> u64 {
    match lease {
        ClaimLease::Until { remaining_ms } => remaining_ms.get(),
        ClaimLease::NotEnforced => panic!("expected an enforced lease, got NotEnforced"),
    }
}

#[test]
fn the_lease_is_the_window_less_the_time_since_the_coverage() {
    let covered_at = Instant::now();
    assert_eq!(
        claim_lease_until(
            WINDOW,
            covered_at,
            covered_at + Duration::from_millis(5_250)
        ),
        lease_ms(19_750),
    );
    assert_eq!(
        claim_lease_until(WINDOW, covered_at, covered_at),
        lease_ms(25_000)
    );
}

/// A part of a millisecond is cut, never rounded up: the child's lease ends
/// no later than the window.
#[test]
fn the_lease_rounds_down_to_the_millisecond() {
    let covered_at = Instant::now();
    assert_eq!(
        claim_lease_until(
            WINDOW,
            covered_at,
            covered_at + Duration::from_micros(1_500)
        ),
        lease_ms(24_998),
    );
}

#[test]
fn a_window_that_passed_gives_a_lease_of_zero() {
    let covered_at = Instant::now();
    assert_eq!(
        claim_lease_until(WINDOW, covered_at, covered_at + WINDOW),
        lease_ms(0)
    );
    assert_eq!(
        claim_lease_until(WINDOW, covered_at, covered_at + WINDOW * 3),
        lease_ms(0)
    );
}

#[test]
fn a_window_above_the_bound_gives_the_bound() {
    let covered_at = Instant::now();
    let window = Duration::from_millis(MAX_CLAIM_LEASE_MS) * 2;
    assert_eq!(
        claim_lease_until(window, covered_at, covered_at),
        lease_ms(MAX_CLAIM_LEASE_MS),
    );
}

/// A held child on a sleeping process whose lease line is `line`.
async fn held_child_on(
    spawner: &Spawner,
    line: ClaimLeaseLine,
) -> (crate::worker::executor::supervisor::SpawnedChild, HeldChild) {
    let (spawned, mut child) = sleeping_child(spawner).await;
    child.claim_lease_line = line;
    (spawned, child)
}

/// Kill the child `spawned` of `spawner` and wait for its exit; the spawner
/// runs on.
async fn kill_child(
    spawner: &Spawner,
    mut spawned: crate::worker::executor::supervisor::SpawnedChild,
) {
    let _outcome = spawner.handle().kill_session(spawned.id).await;
    let _exit = wait_for_exit(&mut spawned.exit, FRAME_WAIT).await;
}

/// Read one parent frame from `stream`, within [`FRAME_WAIT`].
async fn read_parent_frame(stream: &mut tokio::net::UnixStream) -> ParentFrame {
    tokio::time::timeout(FRAME_WAIT, async {
        let mut header = [0_u8; HEADER_BYTES];
        stream
            .read_exact(&mut header)
            .await
            .expect("the header arrives");
        let meta_bytes = u32::from_be_bytes(header[0..4].try_into().unwrap()) as usize;
        let body_bytes = u64::from_be_bytes(header[4..12].try_into().unwrap());
        assert_eq!(body_bytes, 0, "a claim_lease frame has no body");
        let mut meta = vec![0_u8; meta_bytes];
        stream
            .read_exact(&mut meta)
            .await
            .expect("the metadata arrives");
        decode_parent_frame(&meta, Vec::new()).expect("the frame decodes")
    })
    .await
    .expect("a frame arrives in time")
}

/// Whether any byte arrives on `stream` within [`NO_FRAME_PAUSE`].
async fn any_byte_within_pause(stream: &mut tokio::net::UnixStream) -> bool {
    let mut byte = [0_u8; 1];
    matches!(
        tokio::time::timeout(NO_FRAME_PAUSE, stream.read(&mut byte)).await,
        Ok(Ok(count)) if count > 0
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registry_that_no_watchdog_covers_gives_no_lease() {
    let spawner = Spawner::start().unwrap();
    let (spawned, child) = sleeping_child(&spawner).await;
    let live = LiveDispatches::default();
    let held = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child,
        )
        .unwrap();
    assert_eq!(held.claim_lease(), ClaimLease::NotEnforced);
    drop(held);
    end_child(spawner, spawned).await;
}

/// With leases enforced, the lease of a run frame is the window less the
/// age of the coverage at the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_lease_of_a_run_frame_follows_the_coverage() {
    let spawner = Spawner::start().unwrap();
    let (spawned, child) = sleeping_child(&spawner).await;
    let live = LiveDispatches::default();
    let started = Instant::now();
    let coverage = SharedCoverage::new(started - Duration::from_secs(5));
    live.enforce_claim_leases(WINDOW, coverage);
    let held = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child,
        )
        .unwrap();
    let lease = remaining_ms(held.claim_lease());
    let elapsed = u64::try_from(started.elapsed().as_millis()).unwrap();
    assert!(lease <= 20_000, "{lease}");
    assert!(lease >= 20_000 - elapsed - 1, "{lease} after {elapsed} ms");
    drop(held);
    end_child(spawner, spawned).await;
}

/// The launch of the runner beats with stale running recovery on enforces
/// the lease of its window; with it off, none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_launch_enforces_the_lease_only_with_stale_running_recovery_on() {
    let threshold = Duration::from_secs(50);
    for (stale_running, enforced) in [
        (StaleRunningRecovery::On { threshold }, true),
        (StaleRunningRecovery::Off, false),
    ] {
        let spawner = Spawner::start().unwrap();
        let (spawned, child) = sleeping_child(&spawner).await;
        let live = LiveDispatches::default();
        let beats_cancel = CancellationToken::new();
        let (watch, writer) = launch_with_writer(
            LONG_INTERVAL,
            stale_running,
            live.clone(),
            beats_cancel.clone(),
            FailClosedStop::new(CancellationToken::new()),
            crate::worker::liveness::LivenessExitFacts::without_exits_for_test(
                crate::worker::liveness::HeldWork::of_dispatches_for_test(live.clone()),
            ),
            ProcessExit::Standard,
            FRAME_WRITE_BOUND,
            |_coverage| async {},
        )
        .expect("the watchdog thread starts");
        let held = live
            .hold(
                Uuid::new_v4(),
                Utc::now(),
                AttemptLog::FIRST_UNTRACED,
                child,
            )
            .unwrap();
        match (held.claim_lease(), enforced) {
            (ClaimLease::Until { remaining_ms }, true) => {
                assert!(remaining_ms.get() <= 25_000, "{}", remaining_ms.get());
            }
            (ClaimLease::NotEnforced, false) => {}
            (lease, _) => panic!("{stale_running:?} gave {lease:?}"),
        }
        drop(held);
        beats_cancel.cancel();
        let _ended = writer.await;
        tokio::task::spawn_blocking(move || watch.stop())
            .await
            .expect("the watchdog stops");
        end_child(spawner, spawned).await;
    }
}

/// After a confirmed pass, the renewal sends each child that holds a
/// dispatch one `claim_lease` frame with the lease of the new coverage; a
/// child that holds two dispatches gets one frame. With no confirmed pass,
/// no frame comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_confirmed_pass_renews_the_lease_of_each_holding_child_once() {
    let spawner = Spawner::start().unwrap();
    let (ours, mut theirs) = tokio::net::UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    let (spawned, child) = held_child_on(&spawner, ClaimLeaseLine::on(&writer)).await;
    let live = LiveDispatches::default();
    let coverage = SharedCoverage::new(Instant::now() - Duration::from_secs(60));
    live.enforce_claim_leases(WINDOW, coverage.clone());
    let _first = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child.clone(),
        )
        .unwrap();
    let _second = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child,
        )
        .unwrap();
    let renewal = tokio::spawn(renew_claim_leases(
        live.clone(),
        coverage.clone(),
        WINDOW,
        FRAME_WRITE_BOUND,
    ));

    assert!(
        !any_byte_within_pause(&mut theirs).await,
        "no pass was confirmed, so no lease is renewed",
    );
    let confirmed_at = Instant::now();
    coverage.record_confirmed(PassTimes::from_start(confirmed_at));
    let lease = match read_parent_frame(&mut theirs).await {
        ParentFrame::ClaimLease(lease) => remaining_ms(lease),
        other => panic!("expected a claim_lease frame, got {other:?}"),
    };
    let elapsed = u64::try_from(confirmed_at.elapsed().as_millis()).unwrap();
    assert!(
        lease <= 25_000 && lease + elapsed + 1 >= 25_000,
        "{lease} after {elapsed} ms"
    );
    assert!(
        !any_byte_within_pause(&mut theirs).await,
        "one round sends one frame to a child that holds two dispatches",
    );

    renewal.abort();
    end_child(spawner, spawned).await;
}

/// A dispatch with a stop keeps its child's lease renewed: its run is not
/// over in the child, and the stop decides its end, not a lapsed lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_dispatch_keeps_its_child_lease_renewed() {
    let spawner = Spawner::start().unwrap();
    let (ours, mut theirs) = tokio::net::UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    let (spawned, child) = held_child_on(&spawner, ClaimLeaseLine::on(&writer)).await;
    let live = LiveDispatches::default();
    let coverage = SharedCoverage::new(Instant::now());
    live.enforce_claim_leases(WINDOW, coverage.clone());
    let task_id = Uuid::new_v4();
    let claimed_at = Utc::now();
    let _held = live
        .hold(task_id, claimed_at, AttemptLog::FIRST_UNTRACED, child)
        .unwrap();
    assert!(matches!(
        live.request_stop(task_id, claimed_at, StopCause::OperatorCancel),
        StopRouting::Routed { .. }
    ));
    let renewal = tokio::spawn(renew_claim_leases(
        live.clone(),
        coverage.clone(),
        WINDOW,
        FRAME_WRITE_BOUND,
    ));

    coverage.record_confirmed(PassTimes::from_start(Instant::now()));
    assert!(matches!(
        read_parent_frame(&mut theirs).await,
        ParentFrame::ClaimLease(ClaimLease::Until { .. })
    ));

    renewal.abort();
    end_child(spawner, spawned).await;
}

/// A child whose dispatch ended gets no renewal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_with_no_dispatch_gets_no_renewal() {
    let spawner = Spawner::start().unwrap();
    let (ours, mut theirs) = tokio::net::UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    let (spawned, child) = held_child_on(&spawner, ClaimLeaseLine::on(&writer)).await;
    let live = LiveDispatches::default();
    let coverage = SharedCoverage::new(Instant::now());
    live.enforce_claim_leases(WINDOW, coverage.clone());
    let held = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child,
        )
        .unwrap();
    drop(held);
    let renewal = tokio::spawn(renew_claim_leases(
        live.clone(),
        coverage.clone(),
        WINDOW,
        FRAME_WRITE_BOUND,
    ));

    coverage.record_confirmed(PassTimes::from_start(Instant::now()));
    assert!(!any_byte_within_pause(&mut theirs).await);

    renewal.abort();
    end_child(spawner, spawned).await;
}

/// The renewal of a child whose slot holds its line waits alone: the other
/// child gets its renewal for every confirmed pass. The waiting child has at
/// most one renewal in flight: once its line is free, it gets one frame,
/// not one per pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_whose_line_is_held_does_not_hold_back_the_renewal_of_another() {
    let spawner = Spawner::start().unwrap();
    let (stalled_ours, mut stalled_theirs) = tokio::net::UnixStream::pair().unwrap();
    let stalled_writer = test_shared_writer(stalled_ours);
    let (healthy_ours, mut healthy_theirs) = tokio::net::UnixStream::pair().unwrap();
    let healthy_writer = test_shared_writer(healthy_ours);
    let (stalled_spawned, stalled) =
        held_child_on(&spawner, ClaimLeaseLine::on(&stalled_writer)).await;
    let (healthy_spawned, healthy) =
        held_child_on(&spawner, ClaimLeaseLine::on(&healthy_writer)).await;
    let live = LiveDispatches::default();
    let coverage = SharedCoverage::new(Instant::now());
    live.enforce_claim_leases(WINDOW, coverage.clone());
    let _stalled_held = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            stalled,
        )
        .unwrap();
    let _healthy_held = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            healthy,
        )
        .unwrap();
    // The slot of the stalled child holds its line: a frame it cannot write.
    let slot_hold = stalled_writer.lock().await;
    let renewal = tokio::spawn(renew_claim_leases(
        live.clone(),
        coverage.clone(),
        WINDOW,
        FRAME_WRITE_BOUND,
    ));

    for pass in 0..PASSES {
        coverage.record_confirmed(PassTimes::from_start(Instant::now()));
        match read_parent_frame(&mut healthy_theirs).await {
            ParentFrame::ClaimLease(ClaimLease::Until { .. }) => {}
            other => panic!("pass {pass}: expected a claim_lease frame, got {other:?}"),
        }
        tokio::time::sleep(PASS_GAP).await;
    }
    assert!(
        !any_byte_within_pause(&mut stalled_theirs).await,
        "the renewal of the stalled child waits for its line",
    );

    drop(slot_hold);
    assert!(matches!(
        read_parent_frame(&mut stalled_theirs).await,
        ParentFrame::ClaimLease(ClaimLease::Until { .. })
    ));
    assert!(
        !any_byte_within_pause(&mut stalled_theirs).await,
        "a child has at most one renewal in flight",
    );

    renewal.abort();
    kill_child(&spawner, stalled_spawned).await;
    end_child(spawner, healthy_spawned).await;
}

// ---------------------------------------------------------------------------
// The outcomes of one renewal
// ---------------------------------------------------------------------------

/// The writes that fill the socket of a child that reads nothing: far more
/// bytes than any socket buffer holds.
const MAX_FILL_WRITES: usize = 16_384;
const FILL_CHUNK_BYTES: usize = 4_096;

/// Fill the socket of `writer` until it takes no more bytes: the child on
/// the other end reads nothing.
async fn fill_socket(writer: &tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>) {
    let held = writer.lock().await;
    let chunk = [0_u8; FILL_CHUNK_BYTES];
    for _ in 0..MAX_FILL_WRITES {
        match held.try_write(&chunk) {
            Ok(_written) => {}
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return,
            Err(error) => panic!("the fill write failed: {error}"),
        }
    }
    panic!("the socket took {MAX_FILL_WRITES} writes of {FILL_CHUNK_BYTES} bytes");
}

/// The lease of a renewal is computed once the line is held: a renewal that
/// waited for the line gives the window less the wait, never the lease of
/// the moment before the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_behind_a_held_line_gives_the_lease_less_the_wait() {
    let (ours, mut theirs) = tokio::net::UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    let line = ClaimLeaseLine::on(&writer);
    let covered_at = Instant::now();
    let slot_hold = writer.lock().await;
    let renewal = tokio::spawn(async move {
        line.renew(
            || claim_lease_until(WINDOW, covered_at, Instant::now()),
            FRAME_WRITE_BOUND,
        )
        .await
    });
    tokio::time::sleep(LINE_HOLD).await;
    drop(slot_hold);

    let renewed = tokio::time::timeout(RENEWAL_WAIT, renewal)
        .await
        .expect("the renewal ends once the line is free")
        .expect("the renewal task does not panic");
    assert_eq!(renewed, LeaseRenewal::Sent);
    let lease = match read_parent_frame(&mut theirs).await {
        ParentFrame::ClaimLease(lease) => remaining_ms(lease),
        other => panic!("expected a claim_lease frame, got {other:?}"),
    };
    let longest = u64::try_from((WINDOW - LINE_HOLD).as_millis()).unwrap();
    assert!(
        lease <= longest,
        "the lease {lease} ms reaches past the window less the wait ({longest} ms)",
    );
}

/// A renewal waits for the line at most as long as its lease has left: past
/// that it ends as `LineBusy`, far before `FRAME_WRITE_BOUND`, and writes
/// nothing, also once the line is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_behind_a_line_held_past_the_lease_is_line_busy_and_writes_nothing() {
    let (ours, mut theirs) = tokio::net::UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    let line = ClaimLeaseLine::on(&writer);
    let covered_at = Instant::now() - (WINDOW - SHORT_LEASE_LEFT);
    let slot_hold = writer.lock().await;

    let renewed = tokio::time::timeout(
        RENEWAL_WAIT,
        line.renew(
            || claim_lease_until(WINDOW, covered_at, Instant::now()),
            FRAME_WRITE_BOUND,
        ),
    )
    .await
    .expect("the wait for the line ends with the lease, not at FRAME_WRITE_BOUND");
    assert_eq!(renewed, LeaseRenewal::LineBusy);

    drop(slot_hold);
    assert!(!any_byte_within_pause(&mut theirs).await);
}

/// A frame that the child does not take within the write bound: the line
/// reports `WriteStalled` and kills nothing; the renewal of the runner
/// beats marks the child as killed by the worker and kills it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_whose_frame_is_not_written_in_time_kills_the_child() {
    let spawner = Spawner::start().unwrap();
    let (ours, _theirs_never_read) = tokio::net::UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    fill_socket(&writer).await;
    let (mut spawned, child) = held_child_on(&spawner, ClaimLeaseLine::on(&writer)).await;
    let kill_mark = child.kill_mark.clone();
    let coverage = SharedCoverage::new(Instant::now());

    let stalled = child
        .claim_lease_line
        .renew(
            || claim_lease_until(WINDOW, coverage.read().covered_at, Instant::now()),
            SHORT_WRITE_BOUND,
        )
        .await;
    assert_eq!(stalled, LeaseRenewal::WriteStalled);
    assert_eq!(
        kill_mark.read(),
        KillMark::NotKilled,
        "the line kills nothing"
    );

    renew_child_lease(&child, WINDOW, &coverage, SHORT_WRITE_BOUND).await;
    assert_eq!(kill_mark.read(), KillMark::KilledByParent);
    assert!(matches!(
        wait_for_exit(&mut spawned.exit, FRAME_WAIT).await,
        ChildExit::Reaped(ReapedExit::KilledBySignal(_))
    ));
    end_child(spawner, spawned).await;
}

/// Write to the non-blocking `stream` until it takes no more bytes, as the
/// socket of a child that reads nothing; returns the bytes written.
fn fill_std_socket(stream: &mut std::os::unix::net::UnixStream) -> usize {
    let chunk = [0_u8; FILL_CHUNK_BYTES];
    let mut written = 0;
    for _ in 0..MAX_FILL_WRITES {
        match std::io::Write::write(stream, &chunk) {
            Ok(count) => written += count,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return written,
            Err(error) => panic!("the fill write failed: {error}"),
        }
    }
    panic!("the socket took {MAX_FILL_WRITES} writes of {FILL_CHUNK_BYTES} bytes");
}

/// The child drains its socket: read and drop `count` bytes from the
/// blocking `stream`, each read within [`FRAME_WAIT`], and give the stream
/// back.
fn drain_std_socket(
    mut stream: std::os::unix::net::UnixStream,
    count: usize,
) -> std::os::unix::net::UnixStream {
    stream
        .set_read_timeout(Some(FRAME_WAIT))
        .expect("a read timeout on the child end");
    let mut filler = vec![0_u8; count];
    std::io::Read::read_exact(&mut stream, &mut filler).expect("the filler drains");
    stream
}

/// Wait until a renewal holds the line of `writer`: its frame write runs.
async fn line_taken(writer: &tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>) {
    tokio::time::timeout(FRAME_WAIT, async {
        while writer.try_lock().is_ok() {
            tokio::time::sleep(LINE_POLL).await;
        }
    })
    .await
    .expect("a renewal takes the line in time");
}

/// The writer of the stall test: it confirms one pass once `rung` is rung,
/// then waits for its stop.
async fn confirm_one_pass_when_rung(
    coverage: SharedCoverage,
    rung: tokio::sync::oneshot::Receiver<()>,
) {
    match rung.await {
        Ok(()) => coverage.record_confirmed(PassTimes::from_start(Instant::now())),
        Err(_ring_dropped) => {}
    }
    std::future::pending::<()>().await;
}

/// The renewal of the launched beats writes on the runtime that drives the
/// socket of the child (the runtime of the worker), and its write bound
/// runs on that runtime too. A stall of that runtime longer than the bound,
/// while a renewal frame waits on a full socket that the child drains
/// during the stall, kills no child, and the frame lands after the stall. A
/// bound on another runtime would pass during the stall, while the
/// readiness of the socket waits for the stalled runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_on_a_full_socket_outlasts_a_stall_of_the_worker_runtime() {
    let spawner = Spawner::start().unwrap();
    let (mut ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    ours.set_nonblocking(true).unwrap();
    let filled = fill_std_socket(&mut ours);
    let writer = test_shared_writer(tokio::net::UnixStream::from_std(ours).unwrap());
    let (spawned, child) = held_child_on(&spawner, ClaimLeaseLine::on(&writer)).await;
    let kill_mark = child.kill_mark.clone();
    let live = LiveDispatches::default();
    let _held = live
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child,
        )
        .unwrap();
    let (ring, rung) = tokio::sync::oneshot::channel::<()>();
    let (watch, supervised) = launch_with_writer(
        LONG_INTERVAL,
        StaleRunningRecovery::On {
            threshold: WINDOW * FAIL_CLOSED_WINDOW_DIVISOR as u32,
        },
        live.clone(),
        CancellationToken::new(),
        FailClosedStop::new(CancellationToken::new()),
        crate::worker::liveness::LivenessExitFacts::without_exits_for_test(
            crate::worker::liveness::HeldWork::of_dispatches_for_test(live.clone()),
        ),
        ProcessExit::Standard,
        STALL_WRITE_BOUND,
        move |coverage| confirm_one_pass_when_rung(coverage, rung),
    )
    .expect("the writer and watchdog threads start");

    ring.send(()).expect("the writer waits for the ring");
    line_taken(&writer).await;
    let drained =
        block_every_runtime_thread(WORKER_STALL, move || drain_std_socket(theirs, filled)).await;
    assert_eq!(
        kill_mark.read(),
        KillMark::NotKilled,
        "the renewal killed a child that drained its socket during the stall",
    );
    drained.set_nonblocking(true).unwrap();
    let mut theirs = tokio::net::UnixStream::from_std(drained).unwrap();
    let frame = read_parent_frame(&mut theirs).await;
    let exit_after_stall = *spawned.exit.borrow();

    supervised.abort();
    let _aborted = supervised.await;
    tokio::task::spawn_blocking(move || watch.stop())
        .await
        .expect("the watchdog stops");
    end_child(spawner, spawned).await;

    assert_eq!(exit_after_stall, ExitState::Running);
    assert!(
        matches!(frame, ParentFrame::ClaimLease(ClaimLease::Until { .. })),
        "{frame:?}"
    );
}

/// A child that closed its socket: the write fails, and the renewal kills
/// nothing (the slot sees the loss of the child).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_to_a_closed_socket_is_write_failed_and_kills_nothing() {
    let spawner = Spawner::start().unwrap();
    let (ours, theirs) = tokio::net::UnixStream::pair().unwrap();
    drop(theirs);
    let writer = test_shared_writer(ours);
    let (spawned, child) = held_child_on(&spawner, ClaimLeaseLine::on(&writer)).await;
    let coverage = SharedCoverage::new(Instant::now());

    let renewed = child
        .claim_lease_line
        .renew(
            || claim_lease_until(WINDOW, coverage.read().covered_at, Instant::now()),
            FRAME_WRITE_BOUND,
        )
        .await;
    assert!(
        matches!(renewed, LeaseRenewal::WriteFailed(_)),
        "{renewed:?}"
    );
    renew_child_lease(&child, WINDOW, &coverage, FRAME_WRITE_BOUND).await;
    assert_eq!(child.kill_mark.read(), KillMark::NotKilled);
    end_child(spawner, spawned).await;
}

/// A channel that was disposed of: the renewal finds the child gone and
/// writes nothing.
#[tokio::test]
async fn a_renewal_after_the_channel_was_disposed_of_finds_the_child_gone() {
    let (ours, _theirs) = tokio::net::UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    let line = ClaimLeaseLine::on(&writer);
    drop(writer);
    let covered_at = Instant::now();
    assert_eq!(
        line.renew(
            || claim_lease_until(WINDOW, covered_at, Instant::now()),
            FRAME_WRITE_BOUND,
        )
        .await,
        LeaseRenewal::ChildGone,
    );
}
