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
use crate::worker::executor::supervisor::{test_shared_writer, Spawner};

/// The fail-closed window of the tests.
const WINDOW: Duration = Duration::from_secs(25);
/// The longest wait for a renewal frame that must come.
const FRAME_WAIT: Duration = Duration::from_secs(10);
/// The wait for a renewal frame that must not come.
const NO_FRAME_PAUSE: Duration = Duration::from_millis(300);
/// The interval of the beats that the launch tests start; no pass runs in
/// those tests.
const LONG_INTERVAL: Duration = Duration::from_secs(600);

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
            ProcessExit::Standard,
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
    let renewal = tokio::spawn(renew_claim_leases(live.clone(), coverage.clone(), WINDOW));

    assert!(
        !any_byte_within_pause(&mut theirs).await,
        "no pass was confirmed, so no lease is renewed",
    );
    let confirmed_at = Instant::now();
    coverage.record_confirmed(confirmed_at);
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
    let renewal = tokio::spawn(renew_claim_leases(live.clone(), coverage.clone(), WINDOW));

    coverage.record_confirmed(Instant::now());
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
    let renewal = tokio::spawn(renew_claim_leases(live.clone(), coverage.clone(), WINDOW));

    coverage.record_confirmed(Instant::now());
    assert!(!any_byte_within_pause(&mut theirs).await);

    renewal.abort();
    end_child(spawner, spawned).await;
}
