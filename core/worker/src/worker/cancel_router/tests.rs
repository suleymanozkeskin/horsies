use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::*;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::StopRequestFacts;

#[test]
fn parse_cancel_notice_accepts_two_and_three_field_forms_and_rejects_bad_payloads() {
    let id = Uuid::new_v4();

    let two = parse_cancel_notice(&format!("{id} 42")).expect("2-field payload");
    assert_eq!(two.key, AttemptFenceKey::new(id, 42));
    assert_eq!(two.cause, StopCause::OperatorCancel);

    let wf_end = parse_cancel_notice(&format!("{id} 99 4")).expect("3-field wf ending");
    assert_eq!(wf_end.key, AttemptFenceKey::new(id, 99));
    assert_eq!(wf_end.cause, StopCause::WorkflowEnding);

    let wf_stop = parse_cancel_notice(&format!("{id} 100 6")).expect("3-field wf stop_steps");
    assert_eq!(wf_stop.cause, StopCause::WorkflowStopSteps);

    let run_cancel = parse_cancel_notice(&format!("{id} 101 7")).expect("3-field run cancel");
    assert_eq!(run_cancel.cause, StopCause::RunCancel);

    assert!(matches!(
        parse_cancel_notice("only_one_token"),
        Err(NoticeRefused::BadFieldCount { .. })
    ));
    assert!(matches!(
        parse_cancel_notice("not-a-uuid 42"),
        Err(NoticeRefused::TaskIdInvalid { .. })
    ));
    assert!(matches!(
        parse_cancel_notice(&format!("{id} 0")),
        Err(NoticeRefused::ClaimGenerationInvalid { .. })
    ));
    assert!(matches!(
        parse_cancel_notice(&format!("{id} 42 99")),
        Err(NoticeRefused::StopCauseInvalid { .. })
    ));
}

struct MockControl {
    leases_seen: AtomicUsize,
    killed: AtomicBool,
}

impl HeldChildControl for MockControl {
    fn update_seat_lease(&self, _lease: SeatLease) {
        self.leases_seen.fetch_add(1, Ordering::Relaxed);
    }

    fn kill_for_self_stop(&self) -> bool {
        self.killed.store(true, Ordering::Relaxed);
        true
    }
}

/// The lease of a frame is the time that the lease of the last beat has left
/// when the frame is sent, cut to whole microseconds; a lease that ended has
/// none left, and a registry with no lease gives none.
#[test]
fn a_seat_lease_gives_a_frame_the_time_that_it_has_left() {
    let at = Instant::now();
    let lease = SeatLease::Given {
        at,
        left: Duration::from_secs(30),
    };
    let left_after = |passed: Duration| lease.run_lease_at(at + passed).remaining();
    assert_eq!(left_after(Duration::ZERO), Some(Duration::from_secs(30)));
    assert_eq!(
        left_after(Duration::from_nanos(5_000_001_500)),
        Some(Duration::from_micros(24_999_998))
    );
    assert_eq!(left_after(Duration::from_secs(31)), Some(Duration::ZERO));
    assert_eq!(SeatLease::NotGiven.run_lease_at(at), RunLease::NotEnforced);
}

/// The frame of a run and of a wake-up that is sent some time after the last
/// beat carries the time that is left, so the child never holds a lease that
/// reaches past the self-stop window of its worker.
#[test]
fn a_frame_sent_after_the_last_beat_carries_the_time_that_its_lease_has_left() {
    let window = Duration::from_secs(30);
    let since_the_beat = Duration::from_millis(50);
    let held = HeldOccupants::default();
    held.give_lease(Some(window));

    std::thread::sleep(since_the_beat);
    let run = held.attempts.current_run_lease();
    let wake_up = held.wake_ups.current_run_lease();

    for (kind, lease) in [("run", run), ("wake-up", wake_up)] {
        let left = lease.remaining().expect("a beat gave the lease");
        assert!(
            left <= window - since_the_beat,
            "the {kind} frame carries the lease of the beat: {left:?}"
        );
    }
    held.give_lease(None);
    assert_eq!(
        held.attempts.current_run_lease().remaining(),
        Some(Duration::ZERO)
    );
}

#[tokio::test]
async fn live_dispatches_routes_stops_forwards_leases_kills_and_closes() {
    let live = LiveDispatches::new();
    let key = AttemptFenceKey::new(Uuid::new_v4(), 7);
    let bell = CancelBell::default();
    let control = Arc::new(MockControl {
        leases_seen: AtomicUsize::new(0),
        killed: AtomicBool::new(false),
    });

    let held = live
        .hold(
            key,
            bell.clone(),
            Some(Arc::clone(&control) as Arc<dyn HeldChildControl>),
        )
        .unwrap();
    assert_eq!(held.take_stop(), StopTake::NoRequest);

    // Lease sink forwarding.
    live.on_lease_updated(Some(Duration::from_secs(30)));
    assert_eq!(control.leases_seen.load(Ordering::Relaxed), 1);

    // Wrong generation does not match.
    assert_eq!(
        live.request_stop(
            AttemptFenceKey::new(key.task_run_id, 8),
            StopCause::OperatorCancel
        ),
        StopRouting::NotHeld
    );

    // Matching key routes once and wakes bell.
    let notified = bell.notified();
    assert_eq!(
        live.request_stop(key, StopCause::OperatorCancel),
        StopRouting::Routed
    );
    notified.await;

    // Duplicate stop preserves first cause.
    assert_eq!(
        live.request_stop(key, StopCause::ClaimLost),
        StopRouting::AlreadyRequested {
            existing: StopCause::OperatorCancel
        }
    );

    // Taking stop yields it exactly once.
    assert_eq!(
        held.take_stop(),
        StopTake::Requested(StopCause::OperatorCancel)
    );
    assert_eq!(held.take_stop(), StopTake::NoRequest);

    // Self-stop hook kills held child and closes registry fail-closed.
    let outcome = live.kill_held_children(
        &SelfStopReason::DeclaredDead { worker_id: 1 },
        Duration::from_secs(1),
    );
    assert!(matches!(outcome, ChildKillOutcome::AllExited { killed: 1 }));
    assert!(control.killed.load(Ordering::Relaxed));

    drop(held);
    assert!(live.is_empty());
    assert!(matches!(
        live.hold(key, CancelBell::default(), None),
        Err(RegistryClosed)
    ));
}

struct ScriptedPoller {
    answers: HashMap<AttemptFenceKey, AttemptStopState>,
}

impl AttemptStopPoller for ScriptedPoller {
    async fn poll_stop_states(
        &self,
        keys: &[AttemptFenceKey],
    ) -> Result<HashMap<AttemptFenceKey, AttemptStopState>, BrokerError> {
        let mut out = HashMap::new();
        for &k in keys {
            if let Some(&v) = self.answers.get(&k) {
                out.insert(k, v);
            }
        }
        Ok(out)
    }
}

#[tokio::test]
async fn reconcile_held_dispatches_routes_stops_and_claim_loss_only() {
    let live = LiveDispatches::new();
    let k_running = AttemptFenceKey::new(Uuid::new_v4(), 1);
    let k_stopped = AttemptFenceKey::new(Uuid::new_v4(), 2);
    let k_lost = AttemptFenceKey::new(Uuid::new_v4(), 3);

    let h_running = live.hold(k_running, CancelBell::default(), None).unwrap();
    let h_stopped = live.hold(k_stopped, CancelBell::default(), None).unwrap();
    let h_lost = live.hold(k_lost, CancelBell::default(), None).unwrap();

    let mut answers = HashMap::new();
    answers.insert(k_running, AttemptStopState::Running);
    answers.insert(
        k_stopped,
        AttemptStopState::StopRequested(StopRequestFacts {
            stop_cause: AttemptStopCause::WorkflowRunEnding,
            stop_requested_at: Utc::now(),
        }),
    );
    answers.insert(k_lost, AttemptStopState::ClaimLost);

    let routed = reconcile_held_dispatches(&live, &ScriptedPoller { answers })
        .await
        .expect("reconcile succeeds");
    assert_eq!(routed, 2);
    assert_eq!(h_running.take_stop(), StopTake::NoRequest);
    assert_eq!(
        h_stopped.take_stop(),
        StopTake::Requested(StopCause::WorkflowEnding)
    );
    assert_eq!(
        h_lost.take_stop(),
        StopTake::Requested(StopCause::ClaimLost)
    );
}

#[test]
fn live_wake_ups_routes_signals_forwards_leases_and_tracks_held_keys() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct MockControl {
        lease_updates: AtomicUsize,
        killed: AtomicBool,
    }
    impl HeldChildControl for MockControl {
        fn update_seat_lease(&self, _lease: SeatLease) {
            self.lease_updates.fetch_add(1, Ordering::SeqCst);
        }
        fn kill_for_self_stop(&self) -> bool {
            self.killed.store(true, Ordering::SeqCst);
            true
        }
    }

    let live = LiveWakeUps::default();
    let ctrl = Arc::new(MockControl {
        lease_updates: AtomicUsize::new(0),
        killed: AtomicBool::new(false),
    });
    let key = WakeUpFenceKey::new(Uuid::from_u128(42), 7);
    let held = live
        .hold(
            ExecutionMode::Isolated,
            key,
            CancelBell::default(),
            Some(Arc::clone(&ctrl) as Arc<dyn HeldChildControl>),
        )
        .unwrap();

    assert_eq!(live.len(), 1);
    assert!(live.held_keys().contains(&(key.workflow_run_id, 7)));

    // Linger wake -> SuspendLingerNow (a wake cannot downgrade it); the
    // wake of a run reaches its held wake-up at any generation.
    assert_eq!(
        live.route_signal(key, WakeUpSignal::LingerWake),
        WakeUpSignalRouting::Routed
    );
    assert_eq!(held.take_signal(), Some(WakeUpSignal::LingerWake));

    assert_eq!(live.preempt_lingering_of(ExecutionMode::SharedAsync), 0);
    assert_eq!(
        held.take_signal(),
        None,
        "another budget's wake-up is not preempted"
    );
    assert_eq!(live.preempt_lingering_of(ExecutionMode::Isolated), 1);
    assert_eq!(
        live.route_signal(key, WakeUpSignal::LingerWake),
        WakeUpSignalRouting::Routed
    );
    assert_eq!(held.take_signal(), Some(WakeUpSignal::SuspendLingerNow));

    assert_eq!(
        live.wake_run(key.workflow_run_id),
        WakeUpSignalRouting::Routed
    );
    assert_eq!(held.take_signal(), Some(WakeUpSignal::LingerWake));
    assert_eq!(
        live.wake_run(Uuid::from_u128(43)),
        WakeUpSignalRouting::NotHeld
    );
    assert_eq!(live.wake_all(), 1);
    assert_eq!(held.take_signal(), Some(WakeUpSignal::LingerWake));

    live.on_lease_updated(Some(Duration::from_secs(30)));
    assert_eq!(ctrl.lease_updates.load(Ordering::SeqCst), 1);
    assert!(matches!(held.run_lease(), RunLease::Until { .. }));

    let kill_out = live.kill_held_children(
        &SelfStopReason::BeatSilenceElapsed {
            elapsed: Duration::from_secs(120),
            self_stop_after: Duration::from_secs(120),
        },
        Duration::from_secs(5),
    );
    assert_eq!(kill_out, ChildKillOutcome::AllExited { killed: 1 });
    assert!(ctrl.killed.load(Ordering::SeqCst));
    assert!(live
        .hold(ExecutionMode::Isolated, key, CancelBell::default(), None)
        .is_err());

    drop(held);
    assert!(live.is_empty());
}
