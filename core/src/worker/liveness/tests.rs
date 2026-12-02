//! The worker liveness lock and the reaper's owner-gone step together.
//!
//! - A worker process is a probe process: this test binary started again
//!   with the probe variables, which runs only [`liveness_probe_process`].
//!   It takes the liveness lock of its worker id with the production holder
//!   and watchdog ([`start_liveness_lock`]), holds one task that a sleeping
//!   child runs, and sleeps. A test kills it, stops it, cuts its connection, or
//!   waits for it to fail closed.
//! - The reaper is [`owner_gone_step`] on the test database, called every
//!   [`PASS_INTERVAL`] with [`TEST_MARGIN`], or at the instants that a case
//!   names. It judges each probe by the regain bound that the probe
//!   recorded at its take: the bound of the probe's rule.
//! - A case refuses new connections to its database ([`ConnectionGate`]) so
//!   that a probe cannot take its lock again, or holds the liveness row of a
//!   probe ([`RowBlocker`]) so that its generation write waits.
//! - Each test has its database of its own, so the liveness read sees only
//!   the rows of its test.

use std::process::{Child, Command, Stdio};

use chrono::Utc;
use serial_test::serial;
use uuid::Uuid;

use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::core_pool_for_test_url;
use crate::core::config::{HeldResultsBudgetOverride, OutageTolerance};
use crate::db::{ConnectError, ConnectFailure, CorePool, MaskedUrl, DEFAULT_SOCKET_SETTINGS};
use crate::events::{AnyEvent, RecoveryAction};
use crate::telemetry::worker::WorkerTelemetry;
use crate::test_support::migrated_database_url;
use crate::test_support::migrated_pool;
use crate::test_support::sql::{self, TestPool};
use crate::test_support::telemetry::WatchedTelemetry;
use crate::worker::executor::slots::dispatch::AttemptLog;
use crate::worker::executor::supervisor::Spawner;
use crate::worker::held_ends::{HeldEndTicket, HeldEndsCapacity, Reservation};
use crate::worker::recovery::owner_gone::OwnerGoneStep;
use crate::worker::recovery::{owner_gone_step, UnheldOwners};
use crate::worker::runner_beats::{end_child, sleeping_child};

/// The longest wait for an event that a test expects.
const WAIT: Duration = Duration::from_secs(20);

/// How often a test reads the lock table or runs a reaper pass.
const PASS_INTERVAL: Duration = Duration::from_millis(100);

/// The regain bound of a probe that a case lets the reaper judge gone.
const TEST_BOUND: Duration = Duration::from_secs(1);

/// What the reaper of the tests adds to the regain bound that an owner
/// recorded before it judges the owner gone.
const TEST_MARGIN: Duration = Duration::from_secs(1);

/// The span between the two reads that judge a probe of [`TEST_BOUND`]
/// gone: its recorded bound plus [`TEST_MARGIN`].
const TEST_SPAN: Duration = TEST_BOUND.saturating_add(TEST_MARGIN);

/// The time the rows of a gone owner take to be recovered after the span:
/// a few passes and their statements.
const RECOVERY_SLACK: Duration = Duration::from_secs(5);

/// The probe interval of the probes: well below every bound of the tests.
const PROBE_INTERVAL: Duration = Duration::from_millis(100);

/// How long a probe sleeps when no test ends it.
const PROBE_LIFETIME: Duration = Duration::from_secs(120);

/// How long before the second read the second loss of the double-loss case
/// starts: well inside the probe's regain bound, so that the worker lives
/// at the read and takes its lock again after it.
const LOSS_TWO_BEFORE_READ: Duration = Duration::from_secs(2);

const PROBE_URL_ENV: &str = "HORSIES_TEST_LIVENESS_PROBE_URL";
const PROBE_WORKER_ENV: &str = "HORSIES_TEST_LIVENESS_PROBE_WORKER";
const PROBE_BOUND_ENV: &str = "HORSIES_TEST_LIVENESS_PROBE_BOUND_MS";
/// What the probe holds: [`PROBE_HOLDS_DISPATCH`] or [`PROBE_HOLDS_END`].
const PROBE_HOLDS_ENV: &str = "HORSIES_TEST_LIVENESS_PROBE_HOLDS";
/// The probe holds one dispatch, which a sleeping child runs.
const PROBE_HOLDS_DISPATCH: &str = "dispatch";
/// The probe holds one end whose write waits, and no dispatch.
const PROBE_HOLDS_END: &str = "end";
const PROBE_TEST: &str = "worker::liveness::tests::liveness_probe_process";

/// The backend that holds the liveness lock of `$1` in this database.
const HOLDER_SQL: &str = "\
SELECT l.pid
FROM pg_locks l
WHERE l.locktype = 'advisory'
  AND l.granted
  AND l.objsubid = 1
  AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
  AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_worker_liveness_key($1)";

/// A RUNNING row of worker `$2`, claimed 1 s ago and started now.
const SEED_RUNNING_SQL: &str = "\
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution,
    retention_class_key, sent_at, created_at,
    command_fingerprint_version, command_fingerprint, idempotency_key_digest,
    status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
    started_at, finalizing_at, finalizing_by_worker_id,
    worker_pid, worker_hostname, worker_process_name,
    retry_count, max_retries, next_retry_at, good_until, is_workflow_task,
    updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
) VALUES (
    $1, 'liveness_test', 'q_liveness', 100, 'null', NULL, 'ISOLATED',
    'standard_30d', NOW(), NOW(),
    1, decode(repeat('00', 32), 'hex'), NULL,
    'RUNNING', NOW(), NOW() - interval '1 second', $2, NULL,
    NOW(), NULL, NULL,
    7, 'host-a', 'worker-7',
    0, 0, NULL, NULL, FALSE,
    NOW(), FALSE, NULL, NULL
)";

/// A CLAIMED row of worker `$2`, claimed 1 s ago with a live lease.
const SEED_CLAIMED_SQL: &str = "\
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution,
    retention_class_key, sent_at, created_at,
    command_fingerprint_version, command_fingerprint, idempotency_key_digest,
    status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
    started_at, finalizing_at, finalizing_by_worker_id,
    worker_pid, worker_hostname, worker_process_name,
    retry_count, max_retries, next_retry_at, good_until, is_workflow_task,
    updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
) VALUES (
    $1, 'liveness_test', 'q_liveness', 100, 'null', NULL, 'ISOLATED',
    'standard_30d', NOW(), NOW(),
    1, decode(repeat('00', 32), 'hex'), NULL,
    'CLAIMED', NOW(), NOW() - interval '1 second', $2, NOW() + interval '1 minute',
    NULL, NULL, NULL,
    NULL, NULL, NULL,
    0, 0, NULL, NULL, FALSE,
    NOW(), FALSE, NULL, NULL
)";

// ---------------------------------------------------------------------------
// The rule
// ---------------------------------------------------------------------------

fn rule(recovery: LivenessRecovery) -> LivenessRule {
    LivenessRule {
        regain_bound: Duration::from_secs(60),
        probe_interval: LIVENESS_PROBE_INTERVAL,
        recovery,
    }
}

/// The capability each take of a test worker writes: one task, one queue,
/// the isolated class.
fn test_capability() -> WorkerCapability {
    WorkerCapability::new(
        vec!["liveness.test.task".to_owned()],
        vec!["liveness_test_queue".to_owned()],
        vec![crate::core::task::Execution::Isolated],
    )
    .expect("a test capability within the bounds")
}

/// The values each take of a test worker writes next to the regain bound
/// of its rule: this build's line, no outage tolerance, and the lock release bound
/// of the default recovery config with no held end: a claim pass and a
/// release of the claimed rows of one statement of `I` = 30 s plus the
/// cancel end each, a 300 s drain with the wait for a slot past it, and the
/// outcome write drain `I` plus the cancel end.
fn test_record() -> LivenessRecord {
    use crate::worker::stop_bounds::{lock_release_bound, OutcomeWriteDrain, StopClaims};
    LivenessRecord {
        release_line: crate::broker::release_line::RELEASE_LINE,
        outage_tolerance: Duration::ZERO,
        lock_release_bound: lock_release_bound(
            StopClaims::of_worker(
                std::num::NonZeroUsize::new(16).expect("sixteen"),
                Duration::from_secs(30),
            ),
            Duration::from_secs(300),
            OutcomeWriteDrain::of_length(Duration::from_secs(40)),
        ),
    }
}

/// Held ends of a test: 4 ends and a budget of 1 MiB, telemetry off.
pub(super) fn test_held_ends() -> HeldEnds {
    HeldEnds::new(
        HeldEndsCapacity::of_count(std::num::NonZeroUsize::new(4).expect("four")),
        crate::core::config::ResolvedHeldResults::Budget(
            crate::core::config::HeldResultsBudget::new(
                crate::core::config::ByteSize::from_mebibytes(1),
            )
            .expect("a budget in its bound"),
        ),
        crate::worker::reconnect_flush::LockRegains::new(),
        WorkerTelemetry::Off,
    )
}

/// No dispatch and no end held.
fn no_held_work() -> HeldWork {
    HeldWork {
        dispatches: LiveDispatches::default(),
        ends: test_held_ends(),
    }
}

/// Hold one end of `bytes` in `ends`.
fn hold_end(ends: &HeldEnds, bytes: u64) -> HeldEndTicket {
    match ends.reserve(crate::core::config::ByteSize::from_bytes(bytes)) {
        Reservation::Held(ticket) => ticket,
        other => panic!("the test end was not held: {other:?}"),
    }
}

/// A held end alone is a task at risk: past the regain bound, with stale
/// running recovery on, the watchdog fails closed for it as for a held
/// dispatch. With neither held, nothing is at risk.
#[test]
fn a_held_end_alone_is_a_task_at_risk() {
    let past = Duration::from_millis(60_001);
    let held = no_held_work();
    assert_eq!(held.tasks_at_risk(), TasksAtRisk::NoneHeld);

    let ticket = hold_end(&held.ends, 512);
    assert_eq!(held.tasks_at_risk(), TasksAtRisk::Held);
    assert_eq!(
        watch_verdict(
            past,
            rule(LivenessRecovery::FailClosed),
            held.tasks_at_risk()
        ),
        WatchVerdict::FailClosed,
    );

    drop(ticket);
    assert_eq!(held.tasks_at_risk(), TasksAtRisk::NoneHeld);
}

/// The read order of the liveness watchdog: it reads the dispatches, then
/// the ends. An attempt that moves from its dispatch to its hand-over
/// between the two reads (the hand-over is taken while the dispatch is held,
/// then the dispatch drops) is found held by the second read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_that_moves_from_its_dispatch_to_its_hand_over_between_the_reads_is_held() {
    let spawner = Spawner::start().expect("the spawner starts");
    let (spawned, child) = sleeping_child(&spawner).await;
    let held = no_held_work();
    let dispatch = held
        .dispatches
        .hold(
            Uuid::new_v4(),
            Utc::now(),
            AttemptLog::FIRST_UNTRACED,
            child,
        )
        .expect("the registry is open");
    let hand_over = std::sync::Mutex::new(None);

    // Before the first read the hand-over is not taken; between the reads
    // the slot takes it and drops the dispatch, as `child_took_it` and the
    // slot do.
    let at_risk = held.tasks_at_risk_between(|| {
        let taken = held.ends.hand_over();
        drop(dispatch);
        *hand_over.lock().expect("the hand-over lock") = Some(taken);
    });

    assert_eq!(at_risk, TasksAtRisk::Held);
    drop(hand_over);
    assert_eq!(held.tasks_at_risk(), TasksAtRisk::NoneHeld);
    end_child(spawner, spawned).await;
}

/// How long a test waits for a regain wake that must not come.
const NO_WAKE_WAIT: Duration = Duration::from_millis(200);

/// The view of the hold follows the holder: a loss reads not held until the
/// next confirmation. Only a confirmation after a loss wakes `regained`,
/// and the wake is kept when no reader waits; a confirmation of a held lock
/// wakes nothing.
#[tokio::test]
async fn the_hold_view_reads_a_loss_until_the_next_confirmation_and_wakes_at_the_regain() {
    let shared = SharedConfirmation::new(Instant::now());
    let view = LockHoldView(shared.clone());
    assert_eq!(view.hold(), LockHold::Held);
    shared.confirm(Instant::now());
    let woken = tokio::time::timeout(NO_WAKE_WAIT, view.regained()).await;
    assert!(
        woken.is_err(),
        "a confirmation of a held lock woke the reader"
    );

    shared.lose("the session ended".to_owned());
    assert_eq!(
        view.hold(),
        LockHold::NotHeld {
            cause: "the session ended".to_owned(),
        },
    );
    shared.confirm(Instant::now());
    assert_eq!(view.hold(), LockHold::Held);
    tokio::time::timeout(WAIT, view.regained())
        .await
        .expect("the regain before the wait is kept for the reader");
}

/// A start whose answer is unconfirmed reads `LivenessNotHeld` from the claim
/// gate until a confirmation; a confirmed start reads the gate of the held
/// ends.
#[tokio::test]
async fn an_unconfirmed_start_closes_the_claim_gate_until_a_confirmation() {
    use crate::worker::held_ends::{claim_gate, ClaimGate};
    let ends = test_held_ends();
    let started = Instant::now();

    let view = LockHoldView(SharedConfirmation::started(started, TakeVerdict::Confirms));
    assert_eq!(claim_gate(&view, &ends), ends.claim_gate());

    let unconfirmed = SharedConfirmation::started(started, TakeVerdict::Unconfirmed);
    let view = LockHoldView(unconfirmed.clone());
    assert_eq!(claim_gate(&view, &ends), ClaimGate::LivenessNotHeld);
    assert_eq!(unconfirmed.read().confirmed_at, started);
    unconfirmed.confirm(Instant::now());
    view.regained().await;
    assert_eq!(claim_gate(&view, &ends), ends.claim_gate());
}

/// The end of a run that the slot read leaves the dispatch registry: the
/// runner beats, the beat misses and the stop routing never see it, while
/// the liveness watchdog still counts it until its ticket drops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finalizing_task_never_enters_the_beat_set() {
    let spawner = Spawner::start().expect("the spawner starts");
    let (spawned, child) = sleeping_child(&spawner).await;
    let held = no_held_work();
    let task_id = Uuid::new_v4();
    let claimed_at = Utc::now();
    let dispatch = held
        .dispatches
        .hold(task_id, claimed_at, AttemptLog::FIRST_UNTRACED, child)
        .expect("the registry is open");
    assert_eq!(held.dispatches.held_task_ids(), vec![task_id]);

    // The slot read the end: the end is held for its write, then the
    // dispatch guard drops, as the slot drops it when it reads the end.
    let end = hold_end(&held.ends, 2_048);
    drop(dispatch);

    assert_eq!(held.dispatches.held_task_ids(), Vec::<Uuid>::new());
    assert!(held.dispatches.stop_candidates().is_empty());
    assert_eq!(held.dispatches.held_child_pids(), Vec::new());
    assert!(matches!(
        held.dispatches.request_stop(
            task_id,
            claimed_at,
            crate::worker::runner_beats::StopCause::OperatorCancel,
        ),
        crate::worker::runner_beats::StopRouting::NotHeld
    ));
    assert_eq!(held.tasks_at_risk(), TasksAtRisk::Held);

    drop(end);
    assert_eq!(held.tasks_at_risk(), TasksAtRisk::NoneHeld);
    end_child(spawner, spawned).await;
}

/// The watchdog acts only past the regain bound, and fails closed only with
/// stale running recovery on and a task held; otherwise nothing is at risk.
#[test]
fn the_watch_fails_closed_only_past_the_bound_with_a_task_at_risk() {
    let within = Duration::from_secs(60);
    let past = Duration::from_millis(60_001);
    let fail_closed = rule(LivenessRecovery::FailClosed);
    let log_only = rule(LivenessRecovery::LogOnly);

    assert_eq!(
        watch_verdict(within, fail_closed, TasksAtRisk::Held),
        WatchVerdict::WithinBound
    );
    assert_eq!(
        watch_verdict(past, fail_closed, TasksAtRisk::Held),
        WatchVerdict::FailClosed
    );
    assert_eq!(
        watch_verdict(past, fail_closed, TasksAtRisk::NoneHeld),
        WatchVerdict::PastBoundRunOn
    );
    assert_eq!(
        watch_verdict(past, log_only, TasksAtRisk::Held),
        WatchVerdict::PastBoundRunOn
    );
}

/// The fixed order of the fail-closed exits: a database past the worker's
/// line decides exit 82 before a lock lost with a task held decides exit
/// 79; an idle worker past the regain bound runs on (never 79), and a lock
/// confirmed within the bound decides nothing.
#[test]
fn the_decision_puts_the_line_before_the_lock_and_needs_a_held_task_for_79() {
    let bound = Duration::from_secs(1);
    let past = Duration::from_secs(5);
    let now = Instant::now;

    let ends = test_held_ends();
    let _ticket = hold_end(&ends, 1);
    let lost_with_task = LivenessExitFacts::lock_lost_for_test(
        past,
        bound,
        HeldWork {
            dispatches: LiveDispatches::default(),
            ends,
        },
    );
    match lost_with_task.decide(now()) {
        WatchDecision::LockLost { unconfirmed, .. } => assert!(unconfirmed >= past),
        other => panic!("expected LockLost, got {other:?}"),
    }

    let advanced = crate::broker::release_line::ReleaseLine::from_stored(
        crate::broker::release_line::RELEASE_LINE.as_sql() + 1,
    )
    .expect("a line above this build's line");
    lost_with_task
        .line_for_test()
        .note(LineStage::Settled { line: advanced });
    assert_eq!(
        lost_with_task.decide(now()),
        WatchDecision::Superseded {
            stored: LineStage::Settled { line: advanced },
        },
    );

    let idle = LivenessExitFacts::lock_lost_for_test(past, bound, no_held_work());
    match idle.decide(now()) {
        WatchDecision::PastBoundRunOn { unconfirmed, .. } => assert!(unconfirmed >= past),
        other => panic!("an idle worker never exits 79; got {other:?}"),
    }

    let within = LivenessExitFacts::without_exits_for_test(no_held_work());
    assert_eq!(within.decide(now()), WatchDecision::WithinBound);
}

/// The log line of the exit 79 names the time without a confirmed lock and,
/// once the runner beats started, the time without a covered beat pass
/// (`uncovered_s`); before that it says `runner_beats = "not started"`.
#[test]
fn the_exit_79_line_names_both_clocks_or_that_the_beats_have_not_started() {
    let capture = crate::test_support::LogCapture::new();
    let _guard = capture.set_default();
    let facts = LivenessExitFacts::lock_lost_for_test(
        Duration::from_secs(5),
        Duration::from_secs(1),
        no_held_work(),
    );
    let line_start = "worker failed closed: its liveness lock is not held past its regain bound";

    log_lock_lost(&facts, Duration::from_secs(5), "a scripted loss");
    facts.attach_beat_coverage(
        crate::worker::runner_beats::BeatCoverageView::covered_at_for_test(
            Instant::now()
                .checked_sub(Duration::from_secs(3))
                .expect("the monotonic clock is past the test's span"),
        ),
    );
    log_lock_lost(&facts, Duration::from_secs(5), "a scripted loss");

    let lines = capture.lines_starting(tracing::Level::ERROR, line_start);
    assert_eq!(lines.len(), 2, "{lines:?}");
    let (before, after) = (&lines[0], &lines[1]);
    for line in [before, after] {
        assert_eq!(line.field("exit_code"), Some("79"), "{line:?}");
        assert_eq!(line.field("unconfirmed_s"), Some("5.0"), "{line:?}");
    }
    assert_eq!(
        before.field("runner_beats"),
        Some("not started"),
        "{before:?}"
    );
    assert_eq!(before.field("uncovered_s"), None, "{before:?}");
    let uncovered: f64 = after
        .field("uncovered_s")
        .expect("the line names the runner-beat clock")
        .parse()
        .expect("a number of seconds");
    assert!(uncovered >= 3.0, "{uncovered}");
    assert_eq!(after.field("runner_beats"), None, "{after:?}");
}

/// The worker fails closed by the same flag with which its peers recover
/// the RUNNING rows of a gone owner, and the production bounds hold the
/// probe interval well inside the regain bound.
#[test]
fn the_rule_of_the_config_follows_stale_running_recovery() {
    let on = RecoveryConfig::default();
    let off = RecoveryConfig {
        fail_stale_running: false,
        ..RecoveryConfig::default()
    };

    let ride_through = RideThrough::resolve(
        OutageTolerance::none(),
        HeldResultsBudgetOverride::NoOverride,
        "web",
        &on,
        Duration::from_secs(10),
    )
    .expect("the default config holds the regain overhead");

    assert_eq!(
        LivenessRule::of_config(&on, &ride_through).recovery,
        LivenessRecovery::FailClosed
    );
    assert_eq!(
        LivenessRule::of_config(&off, &ride_through).recovery,
        LivenessRecovery::LogOnly
    );
    assert_eq!(
        LivenessRule::of_config(&on, &ride_through).regain_bound,
        ride_through.regain_bound()
    );
    assert!(
        LIVENESS_PROBE_INTERVAL + SESSION_LOCK_STATEMENT_BOUND < ride_through.regain_bound(),
        "a probe and its statement fit in the regain bound"
    );
    assert_ne!(
        LIVENESS_LOCK_LOST_EXIT_CODE,
        crate::worker::runner_beats::RUNNER_HEARTBEAT_LOST_EXIT_CODE
    );
}

/// A lock that another session holds confirms the hold only while every
/// earlier session of the worker recorded its acquisition. A failed lock
/// statement withholds that until the worker takes the lock itself; a
/// failed connection opened no session and changes nothing.
#[test]
fn a_lock_held_elsewhere_confirms_only_while_every_acquisition_is_recorded() {
    let timed_out = SessionLockFailure::TimedOut {
        statement: "lock",
        bound: SESSION_LOCK_STATEMENT_BOUND,
    };
    let no_connection = SessionLockFailure::Connect(ConnectError {
        masked_url: MaskedUrl::for_tests("postgresql://horsies@db.invalid/horsies"),
        cause: ConnectFailure::TimedOut {
            bound: Duration::from_secs(5),
        },
    });

    assert_eq!(
        DroppedSessions::Recorded.after_answer(LockTake::HeldElsewhere),
        (DroppedSessions::Recorded, TakeVerdict::Confirms)
    );
    assert_eq!(
        DroppedSessions::MayHoldUnrecorded.after_answer(LockTake::HeldElsewhere),
        (DroppedSessions::MayHoldUnrecorded, TakeVerdict::Unconfirmed)
    );
    assert_eq!(
        DroppedSessions::MayHoldUnrecorded.after_answer(LockTake::Taken),
        (DroppedSessions::Recorded, TakeVerdict::Confirms)
    );
    assert_eq!(
        DroppedSessions::Recorded.after_failed_take(&timed_out),
        DroppedSessions::MayHoldUnrecorded
    );
    assert_eq!(
        DroppedSessions::Recorded.after_failed_take(&no_connection),
        DroppedSessions::Recorded
    );
    assert_eq!(
        DroppedSessions::MayHoldUnrecorded.after_failed_take(&no_connection),
        DroppedSessions::MayHoldUnrecorded
    );
}

// ---------------------------------------------------------------------------
// The probe process
// ---------------------------------------------------------------------------

/// The connection plan of a test URL, with an isolated environment (test URLs
/// carry their password).
fn test_plan(url: &str) -> ConnectPlan {
    let environment = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &environment).expect("the test URL parses");
    ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("the test connection plan loads")
}

/// The body of a probe process: the liveness lock of the worker id that the
/// test names, with its regain bound and the probe interval of the tests,
/// stale running recovery on, and one task held, which a sleeping child
/// runs. Without the probe variables this test returns at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn liveness_probe_process() {
    let Some(url) = std::env::var_os(PROBE_URL_ENV) else {
        return;
    };
    let url = url.into_string().expect("the probe URL is UTF-8");
    let worker_id = std::env::var(PROBE_WORKER_ENV).expect("the probe names its worker");
    let bound_ms: u64 = std::env::var(PROBE_BOUND_ENV)
        .expect("the probe names its bound")
        .parse()
        .expect("the bound is whole milliseconds");
    let holds = std::env::var(PROBE_HOLDS_ENV).expect("the probe names what it holds");
    let spawner = Spawner::start().expect("the spawner starts");
    let (spawned, child) = sleeping_child(&spawner).await;
    let held = no_held_work();
    let (_dispatch, _end) = match holds.as_str() {
        PROBE_HOLDS_DISPATCH => {
            let dispatch = held
                .dispatches
                .hold(
                    Uuid::new_v4(),
                    Utc::now(),
                    AttemptLog::FIRST_UNTRACED,
                    child,
                )
                .expect("the registry is open");
            (Some(dispatch), None)
        }
        PROBE_HOLDS_END => (None, Some(hold_end(&held.ends, 4_096))),
        other => panic!("the probe does not know what to hold: {other}"),
    };
    let probe_rule = LivenessRule {
        regain_bound: Duration::from_millis(bound_ms),
        probe_interval: PROBE_INTERVAL,
        recovery: LivenessRecovery::FailClosed,
    };
    let started = start_liveness_lock(
        Arc::new(test_plan(&url)),
        &worker_id,
        test_record(),
        &test_capability(),
        probe_rule,
        held,
        ProcessExit::Standard,
        CancellationToken::new(),
    )
    .await
    .expect("the probe takes its lock");
    tokio::time::sleep(PROBE_LIFETIME).await;
    // Reached only when no test ended the process.
    started.running.stop(StopOutcome::Clean).await;
    drop(started.holder);
    end_child(spawner, spawned).await;
}

/// A probe process that the test owns: killed and reaped when dropped.
struct Probe(Child);

impl Probe {
    /// A probe that holds one dispatch.
    fn start(url: &str, worker_id: &str, bound: Duration) -> Probe {
        Probe::start_holding(url, worker_id, bound, PROBE_HOLDS_DISPATCH)
    }

    /// A probe that holds what `holds` names ([`PROBE_HOLDS_ENV`]).
    fn start_holding(url: &str, worker_id: &str, bound: Duration, holds: &str) -> Probe {
        let child = Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", PROBE_TEST, "--nocapture", "--test-threads=1"])
            .env(PROBE_URL_ENV, url)
            .env(PROBE_WORKER_ENV, worker_id)
            .env(PROBE_HOLDS_ENV, holds)
            .env(PROBE_BOUND_ENV, bound.as_millis().to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("the probe process starts");
        Probe(child)
    }

    fn pid(&self) -> libc::pid_t {
        libc::pid_t::try_from(self.0.id()).expect("a process id fits pid_t")
    }

    /// `SIGKILL`, then reap.
    fn kill(&mut self) {
        self.0.kill().expect("the probe is killed");
        let _status = self.0.wait().expect("the probe is reaped");
    }

    /// `SIGSTOP`: the process keeps its connections and runs nothing.
    fn stop(&self) {
        // SAFETY: kill(2) on the pid of a child that this test started and
        // has not reaped.
        let sent = unsafe { libc::kill(self.pid(), libc::SIGSTOP) };
        assert_eq!(sent, 0, "SIGSTOP reaches the probe");
    }

    fn is_running(&mut self) -> bool {
        matches!(self.0.try_wait(), Ok(None))
    }

    /// The exit code, once the probe ended within `bound`.
    async fn exit_code_within(&mut self, bound: Duration) -> Option<i32> {
        let until = Instant::now() + bound;
        loop {
            if let Some(status) = self.0.try_wait().expect("read the probe's state") {
                return status.code();
            }
            assert!(
                Instant::now() < until,
                "the probe did not end within {bound:?}"
            );
            tokio::time::sleep(PASS_INTERVAL).await;
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        // The probe may have ended already; then both calls fail.
        let _killed = self.0.kill();
        let _reaped = self.0.wait();
    }
}

// ---------------------------------------------------------------------------
// The database
// ---------------------------------------------------------------------------

/// The backend that holds the liveness lock of `worker_id`, if any.
async fn holder_backend(pool: &TestPool, worker_id: &str) -> Option<i32> {
    sql::query_scalar(HOLDER_SQL)
        .bind(worker_id)
        .fetch_optional(pool)
        .await
        .expect("read the lock table")
}

/// Wait until a backend holds the liveness lock of `worker_id` (other than
/// `not`, when given), and return it.
async fn wait_for_holder(pool: &TestPool, worker_id: &str, not: Option<i32>) -> i32 {
    let until = Instant::now() + WAIT;
    loop {
        match holder_backend(pool, worker_id).await {
            Some(pid) if Some(pid) != not => return pid,
            Some(_) | None => {}
        }
        assert!(
            Instant::now() < until,
            "no backend took the lock of {worker_id}"
        );
        tokio::time::sleep(PASS_INTERVAL).await;
    }
}

/// End the session of backend `pid`.
async fn terminate(pool: &TestPool, pid: i32) {
    let ended: bool = sql::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(pool)
        .await
        .expect("end the session");
    assert!(ended, "backend {pid} was not ended");
}

/// The committed generation of `worker_id`, when it has a liveness row.
async fn committed_generation(pool: &TestPool, worker_id: &str) -> Option<i64> {
    sql::query_scalar("SELECT generation FROM horsies_worker_liveness WHERE worker_id = $1")
        .bind(worker_id)
        .fetch_optional(pool)
        .await
        .expect("read the liveness row")
}

/// Wait until the liveness row of `worker_id` holds a committed generation
/// other than `not` (when given), and return it. The lock appears in the
/// lock table before the transaction that writes its generation commits.
async fn wait_for_generation(pool: &TestPool, worker_id: &str, not: Option<i64>) -> i64 {
    let until = Instant::now() + WAIT;
    loop {
        match committed_generation(pool, worker_id).await {
            Some(generation) if Some(generation) != not => return generation,
            Some(_) | None => {}
        }
        assert!(
            Instant::now() < until,
            "no new generation of {worker_id} committed"
        );
        tokio::time::sleep(PASS_INTERVAL).await;
    }
}

/// New connections to the test database, refused and accepted again over a
/// connection to the `postgres` database. Open sessions stay open.
struct ConnectionGate {
    admin: tokio_postgres::Client,
    database: String,
}

impl ConnectionGate {
    async fn open(pool: &TestPool, url: &str) -> ConnectionGate {
        let database: String = sql::query_scalar("SELECT current_database()::text")
            .fetch_one(pool)
            .await
            .expect("read the test database name");
        let admin =
            crate::test_support::connect(&crate::test_support::with_database(url, "postgres"))
                .await;
        ConnectionGate { admin, database }
    }

    async fn refuse_new_connections(&self) {
        let sql = format!(
            "ALTER DATABASE \"{}\" ALLOW_CONNECTIONS false",
            self.database
        );
        self.admin
            .batch_execute(&sql)
            .await
            .expect("refuse new connections");
    }

    async fn accept_new_connections(&self) {
        let sql = format!(
            "ALTER DATABASE \"{}\" ALLOW_CONNECTIONS true",
            self.database
        );
        self.admin
            .batch_execute(&sql)
            .await
            .expect("accept new connections");
    }

    /// End the session of backend `pid`, over the admin connection.
    async fn terminate(&self, pid: i32) {
        let ended: bool = self
            .admin
            .query_one("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .expect("end the session")
            .get(0);
        assert!(ended, "backend {pid} was not ended");
    }
}

/// A transaction of the test that holds the liveness row of a worker
/// (`FOR UPDATE`): the next generation write of that worker waits for it.
struct RowBlocker {
    client: tokio_postgres::Client,
    /// The committed generation of the held row.
    generation: i64,
}

impl RowBlocker {
    async fn hold(url: &str, worker_id: &str) -> RowBlocker {
        let client = crate::test_support::connect(url).await;
        client
            .batch_execute("BEGIN")
            .await
            .expect("begin the blocking transaction");
        let generation: i64 = client
            .query_one(
                "SELECT generation FROM horsies_worker_liveness WHERE worker_id = $1 FOR UPDATE",
                &[&worker_id],
            )
            .await
            .expect("lock the liveness row of the worker")
            .get(0);
        RowBlocker { client, generation }
    }

    async fn release(self) {
        self.client
            .batch_execute("ROLLBACK")
            .await
            .expect("end the blocking transaction");
    }
}

/// One RUNNING and one CLAIMED row of `worker_id`.
async fn seed_rows(pool: &TestPool, worker_id: &str) -> (Uuid, Uuid) {
    let running = Uuid::new_v4();
    let claimed = Uuid::new_v4();
    for (sql, task_id) in [(SEED_RUNNING_SQL, running), (SEED_CLAIMED_SQL, claimed)] {
        sql::query(sql)
            .bind(task_id)
            .bind(worker_id)
            .execute(pool)
            .await
            .expect("seed a row of the worker");
    }
    (running, claimed)
}

/// Where a seeded row is now.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RowState {
    /// The live row, with its status.
    Live(String),
    /// The history row, with its status and the kind of its move.
    Moved {
        status: String,
        kind: String,
    },
    Absent,
}

async fn row_state(pool: &TestPool, task_id: Uuid) -> RowState {
    let live: Option<String> =
        sql::query_scalar("SELECT status::text FROM horsies_tasks WHERE id = $1")
            .bind(task_id)
            .fetch_optional(pool)
            .await
            .expect("read the live row");
    if let Some(status) = live {
        return RowState::Live(status);
    }
    let moved: Option<(String, String)> = sql::query_as(
        "SELECT status::text, terminalization_kind::text FROM horsies_task_history \
         WHERE task_id = $1",
    )
    .bind(task_id)
    .fetch_optional(pool)
    .await
    .expect("read the history row");
    match moved {
        Some((status, kind)) => RowState::Moved { status, kind },
        None => RowState::Absent,
    }
}

/// The rows of a gone owner after their recovery: the RUNNING row failed
/// (no retry policy), the CLAIMED row back in its queue.
fn recovered(running: &RowState, claimed: &RowState) -> bool {
    *running
        == RowState::Moved {
            status: "FAILED".to_owned(),
            kind: "FAIL_STALE".to_owned(),
        }
        && *claimed == RowState::Live("PENDING".to_owned())
}

async fn pass(core: &CorePool, memory: &mut UnheldOwners, margin: Duration) -> OwnerGoneStep {
    told_pass(core, memory, margin, &WorkerTelemetry::Off).await
}

/// [`pass`], telling each recovered row to `telemetry`.
async fn told_pass(
    core: &CorePool,
    memory: &mut UnheldOwners,
    margin: Duration,
    telemetry: &WorkerTelemetry,
) -> OwnerGoneStep {
    owner_gone_step(
        core,
        StatementLog::Off,
        &RecoveryConfig::default(),
        memory,
        margin,
        telemetry,
    )
    .await
    .expect("the owner-gone step reads the lock table")
}

/// The recovery events of `task_ids` in `events`: the task id, the action,
/// the task name and the queue of each, sorted by task id.
fn recoveries_of(
    events: Vec<AnyEvent>,
    task_ids: &[Uuid],
) -> Vec<(Uuid, RecoveryAction, String, String)> {
    let mut told: Vec<(Uuid, RecoveryAction, String, String)> = events
        .into_iter()
        .filter_map(|event| match event {
            AnyEvent::TaskRecovered(recovered) if task_ids.contains(&recovered.task_id) => Some((
                recovered.task_id,
                recovered.action,
                recovered.task_name.as_str().to_owned(),
                recovered.queue.as_str().to_owned(),
            )),
            _ => None,
        })
        .collect();
    told.sort_by_key(|(task_id, ..)| *task_id);
    told
}

/// Run passes every [`PASS_INTERVAL`] until one finds the lock of
/// `worker_id` free, and return the instant after that pass, which is no
/// earlier than the end of its read. Panics at a pass that judges an owner
/// gone.
async fn read_until_unheld(
    core: &CorePool,
    memory: &mut UnheldOwners,
    margin: Duration,
    worker_id: &str,
) -> Instant {
    let until = Instant::now() + WAIT;
    loop {
        let step = pass(core, memory, margin).await;
        assert_eq!(step.gone_owners, 0, "{step:?}");
        if memory
            .remembered()
            .iter()
            .any(|remembered| remembered == worker_id)
        {
            return Instant::now();
        }
        assert!(
            Instant::now() < until,
            "no read found the lock of {worker_id} free"
        );
        tokio::time::sleep(PASS_INTERVAL).await;
    }
}

/// Run passes every [`PASS_INTERVAL`] for `window`; panics at a pass that
/// judges an owner gone.
async fn passes_judge_no_owner(
    core: &CorePool,
    memory: &mut UnheldOwners,
    margin: Duration,
    window: Duration,
) {
    let until = Instant::now() + window;
    while Instant::now() < until {
        let step = pass(core, memory, margin).await;
        assert_eq!(step.gone_owners, 0, "{step:?}");
        tokio::time::sleep(PASS_INTERVAL).await;
    }
}

// ---------------------------------------------------------------------------
// The cases
// ---------------------------------------------------------------------------

/// A worker process that is killed with RUNNING and CLAIMED rows: its
/// connection ends with it, so its lock is free, and the reaper recovers
/// both rows within its recorded bound, the margin and a few passes, far
/// inside the stale thresholds. While the process lived, no pass judged it.
#[tokio::test]
async fn a_killed_worker_process_is_recovered_within_the_detection_time() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let mut probe = Probe::start(&url, &worker_id, TEST_BOUND);
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let (running, claimed) = seed_rows(&pool, &worker_id).await;
    let core = core_pool_for_test_url(pool.url());
    let mut memory = UnheldOwners::default();

    // A held lock is never read unheld, with no margin at all.
    let held = pass(&core, &mut memory, Duration::ZERO).await;
    assert_eq!(held.gone_owners, 0);
    assert!(memory.remembered().is_empty(), "the lock was read held");

    probe.kill();
    let killed_at = Instant::now();
    let recovered_at = loop {
        let _step = pass(&core, &mut memory, TEST_MARGIN).await;
        let states = (
            row_state(&pool, running).await,
            row_state(&pool, claimed).await,
        );
        if recovered(&states.0, &states.1) {
            break Instant::now();
        }
        assert!(
            killed_at.elapsed() < TEST_SPAN + RECOVERY_SLACK,
            "the rows of the killed worker were not recovered: {states:?}"
        );
        tokio::time::sleep(PASS_INTERVAL).await;
    };
    core.close();

    let detection = recovered_at.saturating_duration_since(killed_at);
    assert!(
        detection >= TEST_SPAN,
        "{detection:?}: two reads a span apart judge it"
    );
    let stale_threshold =
        Duration::from_millis(RecoveryConfig::default().claimed_stale_threshold_ms);
    assert!(detection < stale_threshold, "{detection:?}");
}

/// Two killed workers whose rules have different regain bounds: each take
/// recorded its own bound, and the reaper recovers each by that recorded
/// bound plus the margin. The shorter bound is recovered first, and neither
/// before its own bound and the margin since its kill.
#[tokio::test]
async fn each_killed_worker_is_recovered_by_its_own_recorded_bound() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let short_id = Uuid::new_v4().to_string();
    let long_id = Uuid::new_v4().to_string();
    let short_bound = Duration::from_secs(2);
    let long_bound = Duration::from_secs(6);
    let mut short_probe = Probe::start(&url, &short_id, short_bound);
    let mut long_probe = Probe::start(&url, &long_id, long_bound);
    for worker_id in [&short_id, &long_id] {
        let _holder = wait_for_holder(&pool, worker_id, None).await;
        let _generation = wait_for_generation(&pool, worker_id, None).await;
    }
    let short_rows = seed_rows(&pool, &short_id).await;
    let long_rows = seed_rows(&pool, &long_id).await;
    let core = core_pool_for_test_url(pool.url());
    let mut memory = UnheldOwners::default();

    short_probe.kill();
    long_probe.kill();
    let killed_at = Instant::now();
    let until = killed_at + long_bound + TEST_MARGIN + RECOVERY_SLACK;
    let mut short_after: Option<Duration> = None;
    let mut long_after: Option<Duration> = None;
    while short_after.is_none() || long_after.is_none() {
        let _step = pass(&core, &mut memory, TEST_MARGIN).await;
        for ((running, claimed), after) in
            [(short_rows, &mut short_after), (long_rows, &mut long_after)]
        {
            let states = (
                row_state(&pool, running).await,
                row_state(&pool, claimed).await,
            );
            if after.is_none() && recovered(&states.0, &states.1) {
                *after = Some(killed_at.elapsed());
            }
        }
        assert!(
            Instant::now() < until,
            "the rows were not recovered: short {short_after:?}, long {long_after:?}"
        );
        tokio::time::sleep(PASS_INTERVAL).await;
    }
    core.close();

    let short_after = short_after.expect("the loop ends when both are recovered");
    let long_after = long_after.expect("the loop ends when both are recovered");
    assert!(
        short_after >= short_bound + TEST_MARGIN,
        "{short_after:?}: recovered before its recorded bound and the margin"
    );
    assert!(
        long_after >= long_bound + TEST_MARGIN,
        "{long_after:?}: recovered before its recorded bound and the margin"
    );
    assert!(
        short_after < long_bound + TEST_MARGIN,
        "{short_after:?}: the shorter recorded bound is recovered sooner"
    );
}

/// A worker that is alive but stalled keeps its connection, so it keeps its
/// lock: no pass judges it gone, and its rows stay.
#[tokio::test]
async fn a_stalled_worker_that_keeps_its_lock_is_never_recovered() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let mut probe = Probe::start(&url, &worker_id, TEST_BOUND);
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let (running, claimed) = seed_rows(&pool, &worker_id).await;
    let core = core_pool_for_test_url(pool.url());
    let mut memory = UnheldOwners::default();

    probe.stop();
    passes_judge_no_owner(&core, &mut memory, TEST_MARGIN, 3 * TEST_SPAN).await;
    core.close();

    assert_eq!(
        row_state(&pool, running).await,
        RowState::Live("RUNNING".to_owned())
    );
    assert_eq!(
        row_state(&pool, claimed).await,
        RowState::Live("CLAIMED".to_owned())
    );
    assert!(
        holder_backend(&pool, &worker_id).await.is_some(),
        "the stalled worker holds its lock"
    );
    probe.kill();
}

/// A connection lost and the lock taken again within the regain bound: the
/// passes, with the span of that bound plus a margin, judge nothing, and the
/// worker runs on with a task held.
#[tokio::test]
async fn a_lock_lost_and_regained_within_the_bound_causes_no_recovery() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let bound = Duration::from_secs(3);
    let span = bound + TEST_MARGIN;
    let mut probe = Probe::start(&url, &worker_id, bound);
    let first = wait_for_holder(&pool, &worker_id, None).await;
    let (running, claimed) = seed_rows(&pool, &worker_id).await;
    let core = core_pool_for_test_url(pool.url());
    let mut memory = UnheldOwners::default();

    let terminated: bool = sql::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(first)
        .fetch_one(&pool)
        .await
        .expect("end the probe's lock session");
    assert!(terminated);
    passes_judge_no_owner(&core, &mut memory, TEST_MARGIN, 2 * span).await;
    core.close();

    let again = wait_for_holder(&pool, &worker_id, Some(first)).await;
    assert_ne!(again, first);
    assert!(
        probe.is_running(),
        "the worker took its lock again and runs on"
    );
    assert_eq!(
        row_state(&pool, running).await,
        RowState::Live("RUNNING".to_owned())
    );
    assert_eq!(
        row_state(&pool, claimed).await,
        RowState::Live("CLAIMED".to_owned())
    );
    probe.kill();
}

/// A connection lost and no new one possible: past its regain bound, with a
/// task held, the worker fails closed and its process ends with
/// [`LIVENESS_LOCK_LOST_EXIT_CODE`].
#[tokio::test]
#[serial(timing)]
async fn a_lock_lost_past_the_bound_makes_the_worker_fail_closed() {
    fails_closed_past_the_bound(PROBE_HOLDS_DISPATCH).await;
}

/// The same with only an end held, whose write waits: the worker fails
/// closed for it, before a peer can judge it gone.
#[tokio::test]
#[serial(timing)]
async fn a_lock_lost_past_the_bound_with_only_a_held_end_makes_the_worker_fail_closed() {
    fails_closed_past_the_bound(PROBE_HOLDS_END).await;
}

/// A probe that holds what `holds` names loses its lock and can open no new
/// connection: it ends with [`LIVENESS_LOCK_LOST_EXIT_CODE`], not before its
/// bound.
async fn fails_closed_past_the_bound(holds: &str) {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let bound = Duration::from_secs(1);
    let mut probe = Probe::start_holding(&url, &worker_id, bound, holds);
    let holder = wait_for_holder(&pool, &worker_id, None).await;
    let database: String = sql::query_scalar("SELECT current_database()::text")
        .fetch_one(&pool)
        .await
        .expect("read the test database name");
    let admin =
        crate::test_support::connect(&crate::test_support::with_database(&url, "postgres")).await;
    let close_sql = format!("ALTER DATABASE \"{database}\" ALLOW_CONNECTIONS false");
    let open_sql = format!("ALTER DATABASE \"{database}\" ALLOW_CONNECTIONS true");

    admin
        .batch_execute(&close_sql)
        .await
        .expect("refuse new connections");
    admin
        .query_one("SELECT pg_terminate_backend($1)", &[&holder])
        .await
        .expect("end the probe's lock session");
    let lost_at = Instant::now();
    let code = probe.exit_code_within(WAIT).await;
    let ended_after = lost_at.elapsed();
    admin
        .batch_execute(&open_sql)
        .await
        .expect("accept connections again");

    assert_eq!(code, Some(LIVENESS_LOCK_LOST_EXIT_CODE));
    // The bound counts from the start of the last confirmation, at most two
    // probe intervals before the loss.
    assert!(
        ended_after + 2 * PROBE_INTERVAL >= bound,
        "the worker ended {ended_after:?} after the loss, before its bound of {bound:?}"
    );
}

/// The stop of a running liveness lock closes its connection: the server
/// releases the lock.
#[tokio::test]
async fn a_stopped_liveness_lock_is_released() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let started = start_liveness_lock(
        Arc::new(test_plan(&url)),
        &worker_id,
        test_record(),
        &test_capability(),
        rule(LivenessRecovery::LogOnly),
        no_held_work(),
        ProcessExit::Standard,
        CancellationToken::new(),
    )
    .await
    .expect("the lock is taken");
    let _holder = wait_for_holder(&pool, &worker_id, None).await;

    started.running.stop(StopOutcome::Clean).await;

    let until = Instant::now() + WAIT;
    while holder_backend(&pool, &worker_id).await.is_some() {
        assert!(Instant::now() < until, "the stopped lock was not released");
        tokio::time::sleep(PASS_INTERVAL).await;
    }
    drop(started.holder);
}

/// The row of a started worker records its release line and its bounds in
/// whole milliseconds, and its capability, next to its generation: the
/// take that makes the worker live publishes what it can run.
#[tokio::test]
async fn a_started_lock_records_the_line_the_bounds_and_the_capability_of_the_worker() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let record = LivenessRecord {
        outage_tolerance: Duration::from_secs(25),
        ..test_record()
    };
    let started = start_liveness_lock(
        Arc::new(test_plan(&url)),
        &worker_id,
        record,
        &test_capability(),
        rule(LivenessRecovery::LogOnly),
        no_held_work(),
        ProcessExit::Standard,
        CancellationToken::new(),
    )
    .await
    .expect("the lock is taken");

    let stored: (i32, i64, i64, i64) = sql::query_as(
        "SELECT release_line, regain_bound_ms, outage_tolerance_ms, lock_release_bound_ms
         FROM horsies_worker_liveness WHERE worker_id = $1",
    )
    .bind(&worker_id)
    .fetch_one(&pool)
    .await
    .expect("read the liveness row");
    assert_eq!(
        stored,
        (
            crate::broker::release_line::RELEASE_LINE.as_sql(),
            60_000,
            25_000,
            // 40 s claim pass + 300 s drain + 60 s for a slot past it + 40 s
            // outcome write drain + 10 s batcher close + 40 s release of the
            // claimed rows + 77.5 s of the steps after it.
            567_500,
        )
    );
    let capability: (Vec<String>, Vec<String>, Vec<String>, bool) = sql::query_as(
        "SELECT c.task_names, c.queues, c.classes, r.draining
         FROM horsies_worker_liveness r
         JOIN horsies_worker_capabilities c ON c.capability_hash = r.capability_hash
         WHERE r.worker_id = $1",
    )
    .bind(&worker_id)
    .fetch_one(&pool)
    .await
    .expect("read the capability of the liveness row");
    assert_eq!(
        capability,
        (
            vec!["liveness.test.task".to_owned()],
            vec!["liveness_test_queue".to_owned()],
            vec!["ISOLATED".to_owned()],
            false,
        )
    );
    started.running.stop(StopOutcome::Clean).await;
    drop(started.holder);
}

/// A worker whose release line is not the settled line is refused at its
/// start: the take tries no lock and writes no row, and the start error is
/// not retryable.
#[tokio::test]
async fn a_start_on_a_database_of_another_line_tries_no_lock() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let own = crate::broker::release_line::RELEASE_LINE.as_sql();
    let requested: String = sql::query_scalar(
        "SELECT outcome FROM horsies_request_line_advance($1, $1 + 1, 'liveness test')",
    )
    .bind(own)
    .fetch_one(&pool)
    .await
    .expect("request an advance away from this build's line");
    assert_eq!(requested, "REQUESTED");
    let worker_id = Uuid::new_v4().to_string();

    let refused = start_liveness_lock(
        Arc::new(test_plan(&url)),
        &worker_id,
        test_record(),
        &test_capability(),
        rule(LivenessRecovery::LogOnly),
        no_held_work(),
        ProcessExit::Standard,
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("a worker of the line that drains is refused");

    assert!(
        matches!(
            refused,
            LivenessStartError::ReleaseLine(LivenessLineRefusal::Superseded { own_line: line, stored })
                if line.as_sql() == own
                    && stored == crate::broker::release_line::LineStage::AdvanceRequested {
                        from: line,
                        to: crate::broker::release_line::ReleaseLine::from_stored(own + 1)
                            .unwrap(),
                    }
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
    assert_eq!(holder_backend(&pool, &worker_id).await, None);
    let rows: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_worker_liveness WHERE worker_id = $1")
            .bind(&worker_id)
            .fetch_one(&pool)
            .await
            .expect("count the liveness rows");
    assert_eq!(rows, 0);
}

/// A holder of `worker_id` on `url`, outside a started lock: the values of
/// [`test_record`] and the probe interval of the tests.
fn test_holder(url: &str, worker_id: &str) -> Holder {
    let record = test_record();
    Holder {
        plan: Arc::new(test_plan(url)),
        worker_id: worker_id.to_owned(),
        statement: LivenessTakeStatement::new(
            worker_id,
            record,
            line_watch_rule().regain_bound,
            &test_capability(),
        ),
        release_line: record.release_line,
        probe_interval: PROBE_INTERVAL,
        shared: SharedConfirmation::new(Instant::now()),
        regained: crate::worker::held_ends::test_held_ends(),
        line: LineWatcher::new(record.release_line, CancellationToken::new()),
        stop_request: Arc::new(OnceLock::new()),
        cancel: CancellationToken::new(),
    }
}

/// Requests the advance from this build's line to the next on `pool`: the
/// takes of this build are refused as superseded from then on.
async fn request_advance_away_from_this_line(pool: &TestPool) -> LivenessLineRefusal {
    let own = crate::broker::release_line::RELEASE_LINE;
    let requested: String = sql::query_scalar(
        "SELECT outcome FROM horsies_request_line_advance($1, $1 + 1, 'liveness test')",
    )
    .bind(own.as_sql())
    .fetch_one(pool)
    .await
    .expect("request an advance away from this build's line");
    assert_eq!(requested, "REQUESTED");
    LivenessLineRefusal::Superseded {
        own_line: own,
        stored: crate::broker::release_line::LineStage::AdvanceRequested {
            from: own,
            to: crate::broker::release_line::ReleaseLine::from_stored(own.as_sql() + 1)
                .expect("the next line is a line"),
        },
    }
}

/// The cause of the hold, or `None` while it is confirmed.
fn lost_cause(shared: &SharedConfirmation) -> Option<String> {
    match shared.read().hold {
        Hold::Confirmed => None,
        Hold::Lost { cause } => Some(cause),
    }
}

/// After a loss, a new session whose take the release line refuses holds
/// nothing, writes no generation, and keeps the hold lost with the refusal
/// as its cause: the worker never counts it as a regain.
#[tokio::test]
async fn a_line_refusal_after_a_loss_keeps_the_hold_lost() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let holder = test_holder(&url, &worker_id);
    let (session, answer) = LockSession::open(&holder.plan, holder.statement.clone())
        .await
        .expect("open the first session");
    let take = answer
        .lock_take(holder.release_line)
        .expect("the settled line is admitted");
    assert_eq!(take, LockTake::Taken);
    let first = wait_for_holder(&pool, &worker_id, None).await;
    let generation = wait_for_generation(&pool, &worker_id, None).await;
    let refusal = request_advance_away_from_this_line(&pool).await;

    let observed = async {
        terminate(&pool, first).await;
        let until = Instant::now() + WAIT;
        while lost_cause(&holder.shared) != Some(refusal.to_string()) {
            assert!(
                Instant::now() < until,
                "no new session met the refusal: {:?}",
                lost_cause(&holder.shared)
            );
            tokio::time::sleep(PASS_INTERVAL).await;
        }
        let refused_at = holder.shared.read().confirmed_at;
        // More reconnects pass; each one is refused again.
        tokio::time::sleep(SESSION_LOCK_RECONNECT_FIRST * 4).await;
        let after = holder.shared.read();
        let backend = holder_backend(&pool, &worker_id).await;
        let generation_after = committed_generation(&pool, &worker_id).await;
        holder.cancel.cancel();
        (refused_at, after, backend, generation_after)
    };
    let ((), (refused_at, after, backend, generation_after)) = tokio::join!(
        hold(&holder, session, take, DroppedSessions::Recorded),
        observed,
    );

    assert_eq!(
        after.hold,
        Hold::Lost {
            cause: refusal.to_string()
        }
    );
    assert_eq!(
        after.confirmed_at, refused_at,
        "a refused take confirms nothing"
    );
    assert_eq!(backend, None, "a refused take holds no lock");
    assert_eq!(generation_after, Some(generation));
    // The refused take, or a probe before the loss, read the request: the
    // line watch drains the worker.
    assert!(
        matches!(holder.line.seen(), LineSeen::Draining { .. }),
        "{:?}",
        holder.line.seen()
    );
}

/// A session whose lock another session holds takes it again at each probe;
/// once the release line refuses the take, the session ends as lost with the
/// refusal as its cause, and the take neither took the lock nor wrote a row.
#[tokio::test]
async fn a_line_refusal_while_another_session_holds_the_lock_ends_the_session() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let holder = test_holder(&url, &worker_id);
    let blocker = crate::test_support::connect(&url).await;
    let blocker_pid: i32 = blocker
        .query_one(
            "SELECT pg_advisory_lock(horsies_worker_liveness_key($1))::text, pg_backend_pid()",
            &[&worker_id],
        )
        .await
        .expect("a session of the test takes the worker's lock")
        .get(1);
    let (mut session, answer) = LockSession::open(&holder.plan, holder.statement.clone())
        .await
        .expect("open the worker's session");
    let take = answer
        .lock_take(holder.release_line)
        .expect("the settled line is admitted");
    assert_eq!(take, LockTake::HeldElsewhere);
    let refusal = request_advance_away_from_this_line(&pool).await;
    let mut dropped = DroppedSessions::Recorded;

    let end = tokio::time::timeout(
        WAIT,
        hold_session(&holder, &mut session, take, &mut dropped),
    )
    .await
    .expect("the refused take ends the session");

    match end {
        HoldEnd::Lost(cause) => assert_eq!(cause, refusal.to_string()),
        HoldEnd::Stopped { .. } => panic!("the session ended without a stop being asked for"),
    }
    assert_eq!(dropped, DroppedSessions::Recorded);
    assert_eq!(holder_backend(&pool, &worker_id).await, Some(blocker_pid));
    assert_eq!(committed_generation(&pool, &worker_id).await, None);
    drop(session);
    drop(blocker);
}

/// The sequence of #1923 on a live worker: a read finds its lock free (loss
/// 1); the worker takes the lock again with a new generation; the new
/// connection breaks (loss 2); and the next read, a span after the first,
/// finds the lock free again, with no read between them. The later read
/// returns the new generation, so no owner is gone, and the worker runs on
/// with its rows.
#[tokio::test]
async fn two_losses_with_a_regain_between_two_reads_mark_no_owner_gone() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let bound = Duration::from_secs(8);
    let span = bound + TEST_MARGIN;
    let mut probe = Probe::start(&url, &worker_id, bound);
    let first = wait_for_holder(&pool, &worker_id, None).await;
    let first_generation = wait_for_generation(&pool, &worker_id, None).await;
    let (running, claimed) = seed_rows(&pool, &worker_id).await;
    let core = core_pool_for_test_url(pool.url());
    let mut memory = UnheldOwners::default();
    let gate = ConnectionGate::open(&pool, &url).await;
    // This pass opens the connection of the core pool that the reads use
    // while the database refuses new connections.
    let held = pass(&core, &mut memory, TEST_MARGIN).await;
    assert_eq!(held.gone_owners, 0);

    // Loss 1: the first read finds the lock free.
    gate.refuse_new_connections().await;
    gate.terminate(first).await;
    let first_read_ended = read_until_unheld(&core, &mut memory, TEST_MARGIN, &worker_id).await;
    gate.accept_new_connections().await;

    // The regain: a new session takes the lock with a new generation.
    let second = wait_for_holder(&pool, &worker_id, Some(first)).await;
    let second_generation = wait_for_generation(&pool, &worker_id, Some(first_generation)).await;
    let loss_two_at = first_read_ended + span - LOSS_TWO_BEFORE_READ;
    assert!(
        Instant::now() < loss_two_at,
        "the worker took its lock again too late for the sequence"
    );
    tokio::time::sleep(loss_two_at.saturating_duration_since(Instant::now())).await;

    // Loss 2, then the second read, a span after the end of the first.
    gate.refuse_new_connections().await;
    gate.terminate(second).await;
    let second_read_at = first_read_ended + span;
    tokio::time::sleep(second_read_at.saturating_duration_since(Instant::now())).await;
    let second_read = pass(&core, &mut memory, TEST_MARGIN).await;
    gate.accept_new_connections().await;

    assert_eq!(second_read.gone_owners, 0, "{second_read:?}");
    assert_eq!(
        memory.remembered(),
        vec![worker_id.clone()],
        "the second read found the lock free"
    );
    assert!(
        second_generation > first_generation,
        "the regain wrote a new, larger generation: {first_generation} then {second_generation}"
    );
    let _third = wait_for_holder(&pool, &worker_id, Some(second)).await;
    core.close();
    assert!(
        probe.is_running(),
        "the worker took its lock again and runs on"
    );
    assert_eq!(
        row_state(&pool, running).await,
        RowState::Live("RUNNING".to_owned())
    );
    assert_eq!(
        row_state(&pool, claimed).await,
        RowState::Live("CLAIMED".to_owned())
    );
    probe.kill();
}

/// One loss past the regain bound: the worker cannot take its lock again
/// and fails closed, so its lock stays free at one generation. Two reads a
/// span apart judge it gone, and its rows are recovered. With telemetry on,
/// each recovered row is told once: the RUNNING row as `RunningFailed`, the
/// CLAIMED row as `ClaimRequeued`.
#[tokio::test]
async fn a_single_loss_past_the_bound_marks_the_owner_gone() {
    let mut watched = WatchedTelemetry::new();
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let mut probe = Probe::start(&url, &worker_id, TEST_BOUND);
    let holder = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let (running, claimed) = seed_rows(&pool, &worker_id).await;
    let gate = ConnectionGate::open(&pool, &url).await;

    gate.refuse_new_connections().await;
    gate.terminate(holder).await;
    let code = probe.exit_code_within(WAIT).await;
    gate.accept_new_connections().await;
    assert_eq!(code, Some(LIVENESS_LOCK_LOST_EXIT_CODE));

    let core = core_pool_for_test_url(pool.url());
    let mut memory = UnheldOwners::default();
    let first_pass_at = Instant::now();
    let mut judged: u64 = 0;
    loop {
        let step = told_pass(&core, &mut memory, TEST_MARGIN, &watched.telemetry).await;
        judged += step.gone_owners;
        let states = (
            row_state(&pool, running).await,
            row_state(&pool, claimed).await,
        );
        if recovered(&states.0, &states.1) {
            break;
        }
        assert!(
            first_pass_at.elapsed() < TEST_SPAN + RECOVERY_SLACK,
            "the rows of the worker were not recovered: {states:?}"
        );
        tokio::time::sleep(PASS_INTERVAL).await;
    }
    core.close();
    assert!(judged > 0, "a pass judged the worker gone");
    let mut expected = vec![
        (
            running,
            RecoveryAction::RunningFailed,
            "liveness_test".to_owned(),
            "q_liveness".to_owned(),
        ),
        (
            claimed,
            RecoveryAction::ClaimRequeued,
            "liveness_test".to_owned(),
            "q_liveness".to_owned(),
        ),
    ];
    expected.sort_by_key(|(task_id, ..)| *task_id);
    assert_eq!(
        recoveries_of(watched.events(), &[running, claimed]),
        expected
    );
}

/// A regain whose generation write does not commit is no regain. The test
/// holds the liveness row of the worker; after a loss, the new session
/// takes the lock and its write waits on that row. The worker does not
/// count the lock while the write waits, and fails closed past its bound
/// while the new session holds the lock.
#[tokio::test]
#[serial(timing)]
async fn a_regain_whose_generation_write_did_not_commit_counts_as_no_regain() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let bound = Duration::from_secs(2);
    let mut probe = Probe::start(&url, &worker_id, bound);
    let first = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let blocker = RowBlocker::hold(&url, &worker_id).await;
    let held_generation = blocker.generation;

    terminate(&pool, first).await;
    let _regained = wait_for_holder(&pool, &worker_id, Some(first)).await;
    let code = probe.exit_code_within(WAIT).await;
    let generation_at_exit = committed_generation(&pool, &worker_id).await;
    blocker.release().await;

    assert_eq!(code, Some(LIVENESS_LOCK_LOST_EXIT_CODE));
    assert_eq!(
        generation_at_exit,
        Some(held_generation),
        "the write of the new session did not commit"
    );
}

/// After a lock statement that did not end, a lock that another session
/// holds confirms nothing. The first new session takes the lock, and its
/// write waits on the row that the test holds past the statement bound, so
/// the worker drops it; the server keeps that session, which holds the lock
/// with no recorded generation. The next session finds the lock held, the
/// worker does not count it, and it fails closed past its bound.
#[tokio::test]
async fn a_lock_held_by_a_session_whose_write_did_not_end_confirms_nothing() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let bound = SESSION_LOCK_STATEMENT_BOUND + Duration::from_secs(3);
    let mut probe = Probe::start(&url, &worker_id, bound);
    let first = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let blocker = RowBlocker::hold(&url, &worker_id).await;
    let held_generation = blocker.generation;

    terminate(&pool, first).await;
    let lost_at = Instant::now();
    let _unrecorded = wait_for_holder(&pool, &worker_id, Some(first)).await;
    let code = probe.exit_code_within(WAIT).await;
    let ended_after = lost_at.elapsed();
    let generation_at_exit = committed_generation(&pool, &worker_id).await;
    blocker.release().await;

    assert_eq!(code, Some(LIVENESS_LOCK_LOST_EXIT_CODE));
    assert!(
        ended_after > SESSION_LOCK_STATEMENT_BOUND,
        "the worker ended {ended_after:?} after the loss, before the write of its new session \
         passed its bound"
    );
    assert_eq!(generation_at_exit, Some(held_generation));
}

/// Set only in the process that
/// [`an_immediate_fail_closed_exit_of_the_liveness_watch_gives_79`] starts.
const EXIT_PROBE_ENV: &str = "HORSIES_TEST_LIVENESS_EXIT_PROBE";
const EXIT_PROBE_TEST: &str = "worker::liveness::tests::immediate_exit_probe";

/// The body of the exit probe: the watchdog of a worker whose exit is
/// immediate fails closed on a thread of its own while the main thread
/// spins. No child holds a task. Without the probe variable this test
/// returns at once.
#[test]
fn immediate_exit_probe() {
    let Some(_probe) = std::env::var_os(EXIT_PROBE_ENV) else {
        return;
    };
    let facts = LivenessExitFacts::without_exits_for_test(no_held_work());
    let exit = ProcessExit::Immediate(crate::process_exit::ExitDrain::OutputOnly);
    let _watch = std::thread::spawn(move || {
        end_lock_lost(&facts, &exit, Duration::from_secs(60), "a scripted loss");
    });
    let until = Instant::now() + WAIT;
    while Instant::now() < until {
        std::hint::spin_loop();
    }
    panic!("the watchdog did not end the process");
}

/// A worker whose exit is immediate: the liveness watchdog that fails
/// closed ends the process with 79 (`LIVENESS_LOCK_LOST_EXIT_CODE`), from
/// its own thread, while the main thread is busy.
#[test]
fn an_immediate_fail_closed_exit_of_the_liveness_watch_gives_79() {
    let status = Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "--exact",
            EXIT_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(EXIT_PROBE_ENV, "1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("the probe process runs");
    assert_eq!(status.code(), Some(LIVENESS_LOCK_LOST_EXIT_CODE));
    assert_eq!(LIVENESS_LOCK_LOST_EXIT_CODE, 79);
}

/// The longest wait for the wake of the held ends in the regain test.
const REGAIN_WAKE_WAIT: Duration = Duration::from_secs(5);
/// How long the regain test lets a waiter run to show that it stays asleep.
const STAYS_ASLEEP: Duration = Duration::from_millis(50);

/// A confirmation of the lock after a loss wakes the held ends that wait
/// between two sends; a confirmation while the lock is held wakes nothing.
#[tokio::test]
async fn a_confirmation_after_a_loss_wakes_the_held_ends() {
    let holder = test_holder("postgresql://horsies@127.0.0.1:1/horsies", "regain-worker");
    let ends = holder.regained.clone();
    let waiter = tokio::spawn(async move { ends.lock_regained().await });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }

    holder.confirm(Instant::now());
    tokio::time::sleep(STAYS_ASLEEP).await;
    assert!(
        !waiter.is_finished(),
        "a confirmation while held woke the ends"
    );

    holder.shared.lose("the session was lost".to_owned());
    holder.confirm(Instant::now());
    tokio::time::timeout(REGAIN_WAKE_WAIT, waiter)
        .await
        .expect("the regain wakes the held ends")
        .expect("the waiter ends");
}

// ---------------------------------------------------------------------------
// The line watch
// ---------------------------------------------------------------------------

/// The rule of the line watch cases: the probe interval of the tests, a
/// regain bound that no case reaches, and no fail-closed stop.
fn line_watch_rule() -> LivenessRule {
    LivenessRule {
        regain_bound: Duration::from_secs(60),
        probe_interval: PROBE_INTERVAL,
        recovery: LivenessRecovery::LogOnly,
    }
}

/// A started lock of `worker_id` on `url` with the line watch rule, whose
/// line watch asks for the stop through `stop`.
async fn start_watched(
    url: &str,
    worker_id: &str,
    stop: &CancellationToken,
) -> StartedLivenessLock {
    start_liveness_lock(
        Arc::new(test_plan(url)),
        worker_id,
        test_record(),
        &test_capability(),
        line_watch_rule(),
        no_held_work(),
        ProcessExit::Standard,
        stop.clone(),
    )
    .await
    .expect("the lock is taken")
}

/// The count of liveness rows of `worker_id`.
async fn liveness_rows(pool: &TestPool, worker_id: &str) -> i64 {
    sql::query_scalar("SELECT count(*) FROM horsies_worker_liveness WHERE worker_id = $1")
        .bind(worker_id)
        .fetch_one(pool)
        .await
        .expect("count the liveness rows")
}

/// Wait until no session holds the liveness lock of `worker_id`.
async fn wait_for_release(pool: &TestPool, worker_id: &str) {
    let until = Instant::now() + WAIT;
    while holder_backend(pool, worker_id).await.is_some() {
        assert!(Instant::now() < until, "the lock was not released");
        tokio::time::sleep(PASS_INTERVAL).await;
    }
}

/// The probe of a held lock reads the stored line: an advance requested
/// from the worker's line asks for the stop of the worker within a probe
/// interval, and the worker keeps its lock and its row until its stop.
#[tokio::test]
async fn a_probe_that_reads_a_request_from_the_worker_line_asks_for_the_stop() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let stop = CancellationToken::new();
    let started = start_watched(&url, &worker_id, &stop).await;
    let holder = wait_for_holder(&pool, &worker_id, None).await;
    let to = crate::test_support::request_advance_past_this_build(&pool).await;

    tokio::time::timeout(WAIT, stop.cancelled())
        .await
        .expect("a probe reads the request and asks for the stop");

    assert_eq!(started.running.line.seen(), LineSeen::Draining { to });
    assert_eq!(holder_backend(&pool, &worker_id).await, Some(holder));
    assert_eq!(liveness_rows(&pool, &worker_id).await, 1);
    let _ended = started.running.stop(StopOutcome::Clean).await;
    drop(started.holder);
}

/// The stop of a worker whose line an advance supersedes ends its
/// liveness row while it holds the lock, then releases the lock: the drain
/// wait of the advance needs no owner-gone span for it.
#[tokio::test]
async fn the_stop_of_a_superseded_worker_ends_its_row_before_the_lock_is_released() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let stop = CancellationToken::new();
    let started = start_watched(&url, &worker_id, &stop).await;
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let to = crate::test_support::request_advance_past_this_build(&pool).await;
    tokio::time::timeout(WAIT, stop.cancelled())
        .await
        .expect("a probe reads the request and asks for the stop");

    let ended = started.running.stop(StopOutcome::Clean).await;

    assert_eq!(ended, LivenessEnd::Superseded { to });
    assert_eq!(liveness_rows(&pool, &worker_id).await, 0);
    wait_for_release(&pool, &worker_id).await;
    drop(started.holder);
}

/// The stop of a worker at its line releases the lock and keeps its row
/// for the sweep, as before the line watch.
#[tokio::test]
async fn the_stop_of_a_worker_at_its_line_keeps_its_row() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let stop = CancellationToken::new();
    let started = start_watched(&url, &worker_id, &stop).await;
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    // Several probes read the settled line.
    tokio::time::sleep(PROBE_INTERVAL * 5).await;

    let ended = started.running.stop(StopOutcome::Clean).await;

    assert_eq!(ended, LivenessEnd::Released);
    assert!(!stop.is_cancelled());
    assert_eq!(liveness_rows(&pool, &worker_id).await, 1);
    wait_for_release(&pool, &worker_id).await;
    drop(started.holder);
}

/// A worker whose probe finds the database past its line (it missed the
/// request) fails closed: the watchdog ends the process with 82, long
/// before its regain bound.
#[tokio::test]
#[serial(timing)]
async fn a_probe_that_reads_a_line_past_the_worker_fails_it_closed_with_82() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let bound = Duration::from_secs(60);
    let mut probe = Probe::start(&url, &worker_id, bound);
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let past = crate::broker::release_line::RELEASE_LINE.as_sql() + 1;

    let _moved = sql::query("UPDATE horsies_release_line SET settled_line = $1")
        .bind(past)
        .execute(&pool)
        .await
        .expect("move the stored line past the worker, as a missed advance");
    let moved_at = Instant::now();
    let code = probe.exit_code_within(WAIT).await;

    assert_eq!(code, Some(RELEASE_LINE_SUPERSEDED_EXIT_CODE));
    assert!(moved_at.elapsed() < bound);
}

/// The stop of a superseded worker that left work (here: claimed rows that
/// its release did not return) keeps its liveness row and releases the
/// lock: the owner-gone rule recovers what the stop left.
#[tokio::test]
async fn the_stop_of_a_superseded_worker_that_left_work_keeps_its_row() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let stop = CancellationToken::new();
    let started = start_watched(&url, &worker_id, &stop).await;
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let to = crate::test_support::request_advance_past_this_build(&pool).await;
    tokio::time::timeout(WAIT, stop.cancelled())
        .await
        .expect("a probe reads the request and asks for the stop");

    let ended = started
        .running
        .stop(StopOutcome::LeftWork(LeftWork::ClaimsLeft))
        .await;

    assert_eq!(ended, LivenessEnd::Superseded { to });
    assert_eq!(liveness_rows(&pool, &worker_id).await, 1);
    wait_for_release(&pool, &worker_id).await;
    drop(started.holder);
}

/// A clean stop of a superseded worker that still owns a CLAIMED and a
/// RUNNING row (a write whose commit Rust cannot judge) keeps its liveness
/// row: `horsies_end_worker_liveness` answers `OWNS_ROWS`.
#[tokio::test]
async fn the_row_end_of_a_superseded_worker_that_owns_rows_keeps_its_row() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let stop = CancellationToken::new();
    let started = start_watched(&url, &worker_id, &stop).await;
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let _rows = seed_rows(&pool, &worker_id).await;
    let to = crate::test_support::request_advance_past_this_build(&pool).await;
    tokio::time::timeout(WAIT, stop.cancelled())
        .await
        .expect("a probe reads the request and asks for the stop");

    let ended = started.running.stop(StopOutcome::Clean).await;

    assert_eq!(ended, LivenessEnd::Superseded { to });
    assert_eq!(liveness_rows(&pool, &worker_id).await, 1);
    wait_for_release(&pool, &worker_id).await;
    drop(started.holder);
}

/// A server refusal of the probe's line read (here 42883: the function is
/// gone, as after a restore to an older schema) proves that the session
/// lives: the lock stays confirmed on the same session, and the watch keeps
/// what it saw.
#[tokio::test]
async fn a_server_refusal_of_the_line_read_keeps_the_lock_confirmed() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let stop = CancellationToken::new();
    let started = start_watched(&url, &worker_id, &stop).await;
    let holder = wait_for_holder(&pool, &worker_id, None).await;
    let _hidden = sql::query(
        "ALTER FUNCTION horsies_release_line_stage() RENAME TO horsies_release_line_stage_hidden",
    )
    .execute(&pool)
    .await
    .expect("hide the probe's function");
    let hidden_at = Instant::now();

    // Several probes meet the refusal.
    tokio::time::sleep(PROBE_INTERVAL * 10).await;
    let after = started.running.shared.read();

    assert_eq!(after.hold, Hold::Confirmed);
    assert!(
        after.confirmed_at > hidden_at,
        "a refused read confirms the session"
    );
    assert_eq!(holder_backend(&pool, &worker_id).await, Some(holder));
    assert_eq!(started.running.line.seen(), LineSeen::AtOwnLine);
    assert!(!stop.is_cancelled());
    let _restored = sql::query(
        "ALTER FUNCTION horsies_release_line_stage_hidden() RENAME TO horsies_release_line_stage",
    )
    .execute(&pool)
    .await
    .expect("restore the probe's function");
    let ended = started.running.stop(StopOutcome::Clean).await;
    assert_eq!(ended, LivenessEnd::Released);
    drop(started.holder);
}

/// A lock statement that only tries an advisory lock and writes nothing: a
/// session for the probe on a server whose transactions are read-only,
/// where the take of the liveness lock (which writes its generation) is
/// refused.
struct TryLockOnly;

impl LockStatement for TryLockOnly {
    type Answer = bool;

    fn sql(&self) -> &'static str {
        "SELECT pg_try_advisory_lock(hashtextextended('horsies-liveness-probe-test', 0)) AS taken"
    }

    fn parameters(&self) -> Vec<&(dyn tokio_postgres::types::ToSql + Sync)> {
        Vec::new()
    }

    fn decode(&self, row: &Row) -> Result<bool, String> {
        row.try_get("taken").map_err(|error| error.to_string())
    }
}

/// `url` with more query parameters.
fn with_query(url: &str, query: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}{query}")
}

/// The probe of a session whose server takes writes confirms the lock and
/// reads the stored line. The probe of a session whose server runs
/// read-only transactions (an old primary that a failover fenced with
/// `default_transaction_read_only`) is a loss: the lock of that server says
/// nothing about the primary where the peers look for it.
#[tokio::test]
async fn a_probe_of_a_session_whose_server_takes_no_writes_is_a_loss() {
    let url = migrated_database_url().await;

    let (writable, _taken) = LockSession::open(&test_plan(&url), TryLockOnly)
        .await
        .expect("a session on the test server");
    let confirmed = probe_step(read_probe(&writable).await);
    assert!(
        matches!(
            &confirmed,
            ProbeStep::Confirmed(Ok(LineStage::Settled { line })) if *line == crate::broker::release_line::RELEASE_LINE
        ),
        "{confirmed:?}"
    );
    drop(writable);

    let read_only_url = with_query(
        &url,
        "target_session_attrs=any&options=-c%20default_transaction_read_only%3Don",
    );
    let (read_only, _taken) = LockSession::open(&test_plan(&read_only_url), TryLockOnly)
        .await
        .expect("a session with read-only transactions, asked for by the URL");
    let lost = probe_step(read_probe(&read_only).await);
    assert!(
        matches!(
            &lost,
            ProbeStep::Lost(cause) if cause.contains("transaction_read_only is on")
        ),
        "{lost:?}"
    );
}

/// The statement of the liveness probe reads the stage function, whose body
/// reads no lock table, and names neither the state function (which reads
/// the advance holder in `pg_locks`) nor `pg_locks`: the probe of every
/// worker every 5 s scans no lock table.
#[test]
fn the_liveness_probe_reads_no_lock_table() {
    let sql = LIVENESS_PROBE.sql();
    assert!(sql.contains("horsies_release_line_stage()"), "{sql}");
    assert!(!sql.contains("horsies_release_line_state"), "{sql}");
    assert!(!sql.contains("pg_locks"), "{sql}");
}

/// An answer whose server columns do not decode: whether the server takes
/// writes is not known, and the server answered, so the lock stays
/// confirmed and the probe logs an error (`ProbeStep::AnswerUnreadable`);
/// it is not a loss.
#[tokio::test]
async fn a_probe_answer_that_does_not_decode_keeps_the_lock_confirmed() {
    let url = migrated_database_url().await;
    let (session, _taken) = LockSession::open(&test_plan(&url), TryLockOnly)
        .await
        .expect("a session on the test server");
    let rows = session
        .query_within(
            "unreadable_probe",
            "SELECT 'maybe'::text AS in_recovery, 'off'::text AS transaction_read_only, \
             NULL::text AS state, NULL::integer AS settled_line, NULL::integer AS target_line",
            &[],
            SESSION_LOCK_STATEMENT_BOUND,
        )
        .await;

    let step = probe_step(rows);

    assert!(
        matches!(
            &step,
            ProbeStep::AnswerUnreadable(RowDecodeError::Shape { .. })
        ),
        "{step:?}"
    );
}

/// A database with no stored release line: the stage function answers no
/// row, and the probe's all-NULL line columns read as no settled line. The
/// lock is confirmed.
#[tokio::test]
async fn a_probe_of_a_database_with_no_stored_line_reads_no_settled_line() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let _deleted = sql::query("DELETE FROM horsies_release_line")
        .execute(&pool)
        .await
        .expect("delete the stored line of the test database");
    let (session, _taken) = LockSession::open(&test_plan(&url), TryLockOnly)
        .await
        .expect("a session on the test server");

    let step = probe_step(read_probe(&session).await);

    assert!(
        matches!(&step, ProbeStep::Confirmed(Ok(LineStage::NotSettled))),
        "{step:?}"
    );
}

/// A probe that reads a line below the worker's (the line moved back, as
/// after a restore of a backup taken before an advance) asks for the stop
/// of the worker; the stop keeps the liveness row and ends with that line.
#[tokio::test]
async fn a_probe_that_reads_a_line_below_the_worker_stops_it_and_keeps_its_row() {
    let pool = migrated_pool().await;
    let url = migrated_database_url().await;
    let worker_id = Uuid::new_v4().to_string();
    let stop = CancellationToken::new();
    let started = start_watched(&url, &worker_id, &stop).await;
    let _holder = wait_for_holder(&pool, &worker_id, None).await;
    let _generation = wait_for_generation(&pool, &worker_id, None).await;
    let older = crate::broker::release_line::RELEASE_LINE.as_sql() - 1;
    let stored = crate::broker::release_line::LineStage::Settled {
        line: ReleaseLine::from_stored(older).expect("this build's line is above 1"),
    };
    let _moved = sql::query("UPDATE horsies_release_line SET settled_line = $1")
        .bind(older)
        .execute(&pool)
        .await
        .expect("move the stored line below the worker");

    tokio::time::timeout(WAIT, stop.cancelled())
        .await
        .expect("a probe reads the older line and asks for the stop");
    assert_eq!(
        started.running.line.seen(),
        LineSeen::NotAdmitted { stored }
    );
    let ended = started.running.stop(StopOutcome::Clean).await;

    assert_eq!(ended, LivenessEnd::LineNotAdmitted { stored });
    assert_eq!(liveness_rows(&pool, &worker_id).await, 1);
    wait_for_release(&pool, &worker_id).await;
    drop(started.holder);
}

/// The end of a stopped lock for each state of its line watch: at its own
/// line, released (exit 0); an advance requested from its line, superseded
/// to the target; a database past its line, advanced while running to the
/// settled line or the target (exit 82: before this rule the stop gave
/// `Released`, exit 0); a line that does not admit it, not admitted.
#[test]
fn the_end_of_a_stopped_lock_follows_what_its_line_watch_saw() {
    use crate::broker::release_line::{LineStage, ReleaseLine, RELEASE_LINE};

    let next = ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1).expect("the next line");
    let after = ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 2).expect("the line after");
    assert_eq!(liveness_end_of(LineSeen::AtOwnLine), LivenessEnd::Released);
    assert_eq!(
        liveness_end_of(LineSeen::Draining { to: next }),
        LivenessEnd::Superseded { to: next }
    );
    let settled_past = LineStage::Settled { line: next };
    assert_eq!(
        liveness_end_of(LineSeen::AdvancedWhileRunning {
            stored: settled_past
        }),
        LivenessEnd::AdvancedWhileRunning {
            stored: settled_past,
            to_line: next,
        }
    );
    let migrating = LineStage::Migrating {
        from: RELEASE_LINE,
        to: next,
    };
    assert_eq!(
        liveness_end_of(LineSeen::AdvancedWhileRunning { stored: migrating }),
        LivenessEnd::AdvancedWhileRunning {
            stored: migrating,
            to_line: next,
        }
    );
    let requested_above = LineStage::AdvanceRequested {
        from: next,
        to: after,
    };
    assert_eq!(
        liveness_end_of(LineSeen::AdvancedWhileRunning {
            stored: requested_above
        }),
        LivenessEnd::AdvancedWhileRunning {
            stored: requested_above,
            to_line: after,
        }
    );
    assert_eq!(
        liveness_end_of(LineSeen::NotAdmitted {
            stored: LineStage::NotSettled
        }),
        LivenessEnd::LineNotAdmitted {
            stored: LineStage::NotSettled
        }
    );
}
