//! Live PostgreSQL tests of the death of a child process that ran one wake-up:
//! a worker coordinator settles the exit of the child. The record of the dead
//! wake-up counts the steps that it recorded, and the next claim turn finds
//! the run on the `ISOLATED` route, with the priority of its start and with the
//! code of the version that the run moves to. The reconcile of the worker adds
//! the steps of a wake-up that it releases to the metric.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::cancel_router::LiveWakeUps;
use crate::worker::claim_pass::{
    PreparedBegunWakeUp, RegisteredTaskBodies, RegisteredWorkflowVersions,
};
use crate::worker::executor::slots::WakeUpSettlement;
use crate::worker::finalize_batch::CloseReport;
use crate::worker::from_manifest::{
    reconcile_claimed_wake_ups_at_the_stop, write_own_stop_past_lost_ends, ReleasesAtTheStop,
};
use crate::worker::held_ends::{
    test_held_ends, test_held_ends_watched, HeldEnds, HELD_ENDS_BYTE_BOUND,
};
use crate::worker::own_stop::OwnStopWrite;
use crate::worker::probation::{ChildExitTrigger, WakeUpOccupantFacts};
use crate::worker::recovery::ReaperPassOptions;
use crate::worker::relay::AppOutboxRelays;
use crate::worker::worker::lost_ends::{LookCause, LostEndRule, LostEndWatch};
use crate::worker::worker::{
    ChildExitInput, ExitedWakeUp, WorkerCoordinator, WorkerCoordinatorConfig,
};
use crate::worker_test_support::telemetry::WatchedTelemetry;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest, WakeUpPolicy,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{ChildProcessExitKind, SeatEndCode};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::lifecycle::ExitFacts;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::pools::{
    open_pools_for_test_url, session_core_pool_for_test_url,
    session_core_pool_for_test_url_with_timeout,
};
use perennial_core_store::broker::terminalization::EndBatchOptions;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::LogCapture;
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowItemOutcome,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::registry::SampleValue;

/// The durable function of these tests, with versions 1 and 2 on shared async
/// wake-ups of priority 50.
const FLOW: &str = "dur.crashes";
/// A start priority that no version declares.
const START_PRIORITY: i16 = 7;
/// The crash limit of the worker: no run of the tests of this file reaches it.
pub(in crate::worker::worker) const CRASH_LIMIT: i16 = 3;

fn version(number: i16) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version: number,
        ..WorkflowSpecConfig::graph(FLOW)
    }
}

pub(in crate::worker::worker) async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(version(1))
        .with_workflow(version(2));
    GraphTestHarness::new(cfg).await
}

/// The worker of `h`, which serves every version on every wake-up route.
pub(super) async fn coordinator(h: &GraphTestHarness) -> WorkerCoordinator {
    coordinator_holding_in(h, test_held_ends()).await
}

/// [`coordinator`] whose metrics are those of `watched`.
async fn watched_coordinator(
    h: &GraphTestHarness,
    watched: &WatchedTelemetry,
) -> WorkerCoordinator {
    let seat = NonZeroUsize::MIN;
    let held_ends = test_held_ends_watched(seat, HELD_ENDS_BYTE_BOUND, watched.telemetry.clone());
    coordinator_holding_in(h, held_ends).await
}

/// [`coordinator`] with the held end store `held_ends`.
async fn coordinator_holding_in(h: &GraphTestHarness, held_ends: HeldEnds) -> WorkerCoordinator {
    coordinator_claiming(h, held_ends, ClaimLimit::from_constant(1)).await
}

/// [`coordinator`] with the held end store `held_ends`, which claims at most
/// `claim_limit` wake-ups in one turn.
pub(in crate::worker::worker) async fn coordinator_claiming(
    h: &GraphTestHarness,
    held_ends: HeldEnds,
    claim_limit: ClaimLimit,
) -> WorkerCoordinator {
    let versions = h.ids.workflow_versions.values();
    let served = versions.map(|id| (*id, ExecutionMode::SharedAsync));
    coordinator_serving(
        h,
        held_ends,
        claim_limit,
        RegisteredWorkflowVersions::from_ids(served),
    )
    .await
}

/// [`coordinator_claiming`] that claims on every wake-up route and serves only
/// the versions `served`.
async fn coordinator_serving(
    h: &GraphTestHarness,
    held_ends: HeldEnds,
    claim_limit: ClaimLimit,
    served: RegisteredWorkflowVersions,
) -> WorkerCoordinator {
    WorkerCoordinator::new(
        Arc::clone(&h.pool),
        Arc::new(session_core_pool_for_test_url(h.db.url(), 2)),
        StatementLog::Off,
        None,
        open_pools_for_test_url(h.db.url()),
        AppOutboxRelays::none(),
        WorkerCoordinatorConfig {
            registration: perennial_core_store::test_support::registries::registration_of(
                &h.pool,
                h.ids.worker_id,
            )
            .await,
            routes: Vec::new(),
            isolated_routes: HashMap::new(),
            registered_bodies: RegisteredTaskBodies::default(),
            wake_up_routes: h.all_wake_up_routes(),
            registered_workflow_versions: served,
            segment_limits: HashMap::new(),
            wake_up_policy: Some(WakeUpPolicy::with_crash_limit(CRASH_LIMIT).expect("a policy")),
            claim_limit,
            claim_lease: Duration::from_secs(60),
            max_claim_renew_age: Duration::from_secs(180),
            end_batch_flushers: NonZeroUsize::MIN,
            end_batch_queue_capacity: 16,
            end_batch_options: EndBatchOptions::default(),
            held_ends,
            owner_death_span: Duration::from_secs(30),
            reaper_options: ReaperPassOptions::default(),
            live_wake_ups: LiveWakeUps::default(),
        },
    )
}

pub(in crate::worker::worker) async fn start_with_its_own_priority(h: &GraphTestHarness) -> Uuid {
    let mut item = WorkflowStartItem::new(FLOW, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.priority_override = Some(START_PRIORITY);
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    let started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("the start");
    match started.item {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        replayed @ StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("expected a started run, got {replayed:?}")
        }
    }
}

/// The wake-up that the next claim turn of `worker` begins; `None` when the
/// turn finds none.
async fn next_wake_up(worker: &WorkerCoordinator) -> Option<PreparedBegunWakeUp> {
    let modes = [ExecutionMode::Isolated, ExecutionMode::SharedAsync];
    let mut begun = Vec::new();
    let _turn = worker
        .run_wake_up_claim_turn(
            &modes,
            1,
            Vec::new(),
            &CancellationToken::new(),
            |wake_up| {
                begun.push(wake_up);
            },
        )
        .await
        .expect("the claim turn");
    begun.into_iter().next()
}

/// Settles the death of a child process that ran only `wake_up`, after
/// `occupants_done` earlier occupants.
async fn settle_the_death_of_its_child(
    worker: &WorkerCoordinator,
    wake_up: PreparedBegunWakeUp,
    occupants_done: u64,
) -> WakeUpSettlement {
    let run = wake_up.workflow_run_id;
    let exit_facts =
        ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).expect("valid exit facts");
    let exited = [ExitedWakeUp {
        facts: WakeUpOccupantFacts {
            workflow_run_id: run,
            workflow_version_id: wake_up.workflow_version_id,
            workflow_name: FLOW.to_owned(),
            current_suspect_count: 0,
            current_placement: 1,
            stuck: crate::worker::probation::WakeUpStuck::NotStuck,
            own_time_limit_passed: false,
        },
        wake_up,
    }];
    let settled = worker
        .settle_child_exit(&ChildExitInput {
            execution_mode: ExecutionMode::SharedAsync,
            occupants_done,
            trigger: ChildExitTrigger::UnexpectedDeath { exit_facts },
            occupants: &[],
            wake_ups: &exited,
            loss: "Worker child lost: child died: killed by signal 11",
            blocked_loop: None,
        })
        .await;
    match settled.wake_up_outcomes.as_slice() {
        [(ended, settlement)] if *ended == run => *settlement,
        other => panic!("expected the settlement of the run {run}, got {other:?}"),
    }
}

/// Settles the death of a fresh child process that ran only `wake_up`: the
/// crash is blamed on the wake-up, and its run runs alone from then on.
async fn blame_the_death_of_its_child(worker: &WorkerCoordinator, wake_up: PreparedBegunWakeUp) {
    assert_eq!(
        settle_the_death_of_its_child(worker, wake_up, 0).await,
        WakeUpSettlement::Released(WakeUpReleaseOutcome::Released)
    );
}

pub(super) async fn stop(worker: WorkerCoordinator, h: GraphTestHarness) {
    assert_eq!(
        worker.shutdown().await.batcher,
        CloseReport::FlushersDrained
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_with_its_own_start_priority_is_claimed_again_after_the_death_of_its_child() {
    let h = fixture().await;
    let worker = coordinator(&h).await;
    let run = start_with_its_own_priority(&h).await;
    let first = next_wake_up(&worker).await.expect("the first wake-up");
    assert_eq!(
        (first.workflow_run_id, first.priority),
        (run, START_PRIORITY)
    );
    blame_the_death_of_its_child(&worker, first).await;
    let next = next_wake_up(&worker).await;
    assert_eq!(
        next.map(|wake_up| {
            (
                wake_up.workflow_run_id,
                wake_up.execution_mode,
                wake_up.priority,
            )
        }),
        Some((run, ExecutionMode::Isolated, START_PRIORITY)),
        "a claim reads the entry on the ISOLATED route"
    );
    stop(worker, h).await;
}

/// The wake-up that replays a version move runs the code of the new version.
/// The one after its crash replays the same move, so it runs that code too.
#[tokio::test]
async fn the_wake_up_after_a_crash_in_a_version_move_runs_the_code_of_the_new_version() {
    let h = fixture().await;
    let worker = coordinator(&h).await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let moved = h
        .command(run, WorkflowRunCommandAction::MoveToVersion { version: 2 })
        .await;
    assert!(
        matches!(
            moved,
            Ok(CommandAnswer::VersionMoveRecorded { version: 2, .. })
        ),
        "{moved:?}"
    );
    let version_2 = h.ids.workflow_versions[&(FLOW.to_owned(), 2)];
    let code_and_move =
        |wake_up: &PreparedBegunWakeUp| (wake_up.workflow_version, wake_up.pending_version_id);

    let first = next_wake_up(&worker).await.expect("the first wake-up");
    assert_eq!(code_and_move(&first), (2, Some(version_2)));
    blame_the_death_of_its_child(&worker, first).await;
    let next = next_wake_up(&worker)
        .await
        .expect("the wake-up after the crash");
    assert_eq!(next.execution_mode, ExecutionMode::Isolated);
    assert_eq!(
        code_and_move(&next),
        (2, Some(version_2)),
        "the move to version 2 is replayed with the code of version 2"
    );
    stop(worker, h).await;
}

/// The begun wake-up of `wake_up`, as the engine takes it: a repeated begin of
/// its claim answers it.
async fn begun_of(h: &GraphTestHarness, wake_up: &PreparedBegunWakeUp) -> BegunWakeUp {
    let repeat = BeginWakeUpRequest {
        workflow_run_id: wake_up.workflow_run_id,
        retention_class_id: wake_up.retention_class_id,
        worker_id: wake_up.worker_id,
        claim_generation: wake_up.claim_generation,
        served_version_ids: None,
        crash_limit: Some(CRASH_LIMIT),
    };
    match begin_wake_up(&h.pool, StatementLog::Off, &repeat)
        .await
        .expect("the repeated begin")
    {
        BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
        other @ (BeginWakeUpOutcome::Begun(_)
        | BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("expected a begun wake-up, got {other:?}"),
    }
}

/// A dead child reports no step count. A wake-up that died alone in a fresh
/// child is released with a blame; one that died in a reused child is kept for
/// its confirmation. The record of each counts the two steps.
#[tokio::test]
async fn the_record_of_a_wake_up_that_died_with_its_child_counts_the_steps_that_it_recorded() {
    let h = fixture().await;
    let worker = coordinator(&h).await;
    for (occupants_done, seat_end) in [
        (0, SeatEndCode::CrashedAloneInFreshChildProcess),
        (1, SeatEndCode::LostInReusedChildProcess),
    ] {
        let run = h.start_graph(FLOW, 1, b"{}").await;
        let wake_up = next_wake_up(&worker).await.expect("the wake-up");
        assert_eq!(wake_up.workflow_run_id, run);
        h.record_two_values_and_die(&begun_of(&h, &wake_up).await)
            .await;
        let _settled = settle_the_death_of_its_child(&worker, wake_up, occupants_done).await;
        let record = h
            .db
            .client()
            .query_one(
                "SELECT ended_how, steps_recorded FROM perennial.perennial_workflow_run_wake_ups \
                     WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("one record of the wake-up");
        assert_eq!(
            (record.get::<_, i16>(0), record.get::<_, i32>(1)),
            (seat_end.to_db_code(), 2)
        );
        let moved =
            h.db.client()
                .execute(
                    "UPDATE perennial.perennial_wake_up_queue \
                 SET due_at = perennial.perennial_now() + interval '1 hour' WHERE workflow_run_id = $1",
                    &[&run],
                )
                .await
                .expect("hold the run back");
        assert_eq!(moved, 1);
    }
    stop(worker, h).await;
}

/// A worker that lost sight of a begun wake-up releases it at its reconcile. No
/// child reported its steps, so the metric gets them from its record.
#[tokio::test]
async fn the_reconcile_adds_the_steps_of_a_wake_up_that_it_releases_to_the_metric() {
    let h = fixture().await;
    let watched = WatchedTelemetry::new();
    let worker = watched_coordinator(&h, &watched).await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let wake_up = next_wake_up(&worker).await.expect("the wake-up");
    h.record_two_values_and_die(&begun_of(&h, &wake_up).await)
        .await;
    let reconciled = worker
        .reconcile_claimed_wake_ups(&HashSet::new())
        .await
        .expect("the reconcile");
    assert_eq!(reconciled.released_unhosted, 1);
    assert_eq!(
        watched.series(MetricId::WorkflowStepsRecorded),
        vec![(Vec::new(), SampleValue::Counter(2))]
    );
    let ended_how: i16 =
        h.db.client()
            .query_one(
                "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("one record of the wake-up")
            .get(0);
    assert_eq!(
        ended_how,
        SeatEndCode::NotHeldByWorker.to_db_code(),
        "the worker lives, and it does not hold the wake-up"
    );
    stop(worker, h).await;
}

/// The rule of the lost ends of the worker of `h`, as its present registration has it.
async fn own_rule(h: &GraphTestHarness) -> LostEndRule {
    LostEndRule {
        booted_at: registration_of(&h.pool, h.ids.worker_id).await.booted_at,
        confirm_after: Duration::from_secs(5),
        look_every: Duration::from_secs(150),
    }
}

/// The worker that the entry of `run` names, and how its last wake-up ended.
async fn claim_and_end_of(h: &GraphTestHarness, run: Uuid) -> (Option<i32>, Option<i16>) {
    let row =
        h.db.client()
            .query_one(
                "SELECT q.worker_id, w.ended_how \
                 FROM perennial.perennial_wake_up_queue q \
                 LEFT JOIN perennial.perennial_workflow_run_wake_ups w \
                   ON w.workflow_run_id = q.workflow_run_id \
                 WHERE q.workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("the entry of the run");
    (row.get(0), row.get(1))
}

/// A failover lost the end of a wake-up, and the worker stops before its listener is back:
/// no reconcile ran. The stop releases the wake-up, so the run is due at once, and the row
/// of the worker gets its stop. The reaper has nothing to wait for.
#[tokio::test]
async fn the_stop_releases_a_wake_up_whose_end_a_failover_lost_and_then_writes_itself() {
    let h = fixture().await;
    let worker = coordinator(&h).await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let wake_up = next_wake_up(&worker).await.expect("the wake-up");
    let _begun = begun_of(&h, &wake_up).await;
    let own = own_rule(&h).await;
    let first = worker.write_own_stop().await;
    assert!(matches!(first, OwnStopWrite::NotMatched), "{first:?}");

    let stopped = write_own_stop_past_lost_ends(&worker, own, ReleasesAtTheStop::MayTry).await;

    assert!(
        matches!(stopped, OwnStopWrite::Written { .. }),
        "{stopped:?}"
    );
    let not_held = SeatEndCode::NotHeldByWorker.to_db_code();
    assert_eq!(claim_and_end_of(&h, run).await, (None, Some(not_held)));
    stop(worker, h).await;
}

/// The bound of each statement of the worker in the test below, in seconds.
const SHORT_BOUND_SECONDS: u32 = 3;

/// Another session holds the entry of a wake-up that this worker shows claimed. The stop
/// waits for it once, and not again before it writes itself. A claim pass that waited for
/// it does not ask the next pass for the same wait; after another error it asks.
#[tokio::test]
async fn a_lock_of_another_session_costs_the_stop_one_wait_and_the_claim_passes_one() {
    let mut h = fixture().await;
    let short = session_core_pool_for_test_url_with_timeout(h.db.url(), 4, SHORT_BOUND_SECONDS);
    h.pool = Arc::new(short);
    let worker = coordinator(&h).await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let wake_up = next_wake_up(&worker).await.expect("the wake-up");
    let _begun = begun_of(&h, &wake_up).await;
    let own = own_rule(&h).await;
    let holder = h.db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE",
            &[&run],
        )
        .await
        .expect("the holder takes the entry");
    assert_eq!(held, 1);

    worker.note_wake_up_claim_reconcile_needed();
    let releases = reconcile_claimed_wake_ups_at_the_stop(&worker).await;
    assert_eq!(releases, ReleasesAtTheStop::TimeUsedUp);
    let waited_once = Instant::now();
    let stopped = write_own_stop_past_lost_ends(&worker, own, releases).await;
    assert!(matches!(stopped, OwnStopWrite::NotMatched), "{stopped:?}");
    assert!(waited_once.elapsed() < Duration::from_secs(SHORT_BOUND_SECONDS.into()));

    let behind_the_lock = worker
        .reconcile_claimed_wake_ups_while_serving(HashSet::new())
        .await
        .expect_err("the holder keeps its lock");
    assert!(behind_the_lock.waited_in_the_server(), "{behind_the_lock}");
    assert!(!worker.take_wake_up_claim_reconcile_needed());

    let mut watch = LostEndWatch::start(own, Instant::now());
    for (cause, asks) in [(LookCause::AfterReconnect, false), (LookCause::Due, true)] {
        let ended = worker.look_for_lost_ends(&mut watch, Instant::now(), cause);
        assert_eq!(ended.await.expect("the look"), 0);
        assert_eq!(
            worker.take_wake_up_claim_reconcile_needed(),
            asks,
            "{cause:?}"
        );
    }

    holder.batch_execute("COMMIT").await.expect("commit");
    h.pool.close();
    let not_sent = worker
        .reconcile_claimed_wake_ups_while_serving(HashSet::new())
        .await
        .expect_err("the pool is closed");
    assert!(!not_sent.waited_in_the_server(), "{not_sent}");
    assert!(worker.take_wake_up_claim_reconcile_needed());
    stop(worker, h).await;
}

/// The bound of each statement of the worker in the test below, in seconds: longer than one
/// first wait for each locked run.
const BOUND_OF_THREE_WAITS_SECONDS: u32 = 5;

/// Another session holds the entries of three wake-ups that this worker shows claimed. The
/// releases wait for it one bound together, and not one bound each. The wake-up that no
/// session holds comes last: it is released, and its recorded steps are counted, although the reconcile
/// ends with the error of a lock.
#[tokio::test]
async fn the_releases_of_one_reconcile_share_one_wait_and_count_what_they_released() {
    let mut h = fixture().await;
    let url = h.db.url().to_owned();
    let bound = BOUND_OF_THREE_WAITS_SECONDS;
    h.pool = Arc::new(session_core_pool_for_test_url_with_timeout(&url, 4, bound));
    let watched = WatchedTelemetry::new();
    let worker = watched_coordinator(&h, &watched).await;
    let mut runs = Vec::new();
    for number in 0..4 {
        let _run = h.start_graph(FLOW, 1, b"{}").await;
        let wake_up = next_wake_up(&worker).await.expect("the wake-up");
        let begun = begun_of(&h, &wake_up).await;
        if number == 3 {
            h.record_two_values_and_die(&begun).await;
        }
        runs.push(begun.workflow_run_id);
    }
    assert!(runs.is_sorted(), "the releases go in the order of the runs");
    let (free, locked) = runs.split_last().expect("four runs");
    let holder = h.db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = ANY($1) FOR UPDATE",
            &[&locked],
        )
        .await
        .expect("the holder takes the entries");
    assert_eq!(held, 3);

    let began = Instant::now();
    let refused = worker
        .reconcile_claimed_wake_ups(&HashSet::new())
        .await
        .expect_err("the holder keeps its locks");
    let waited = began.elapsed();
    assert!(refused.waited_in_the_server(), "{refused}");
    assert!(waited < Duration::from_secs(bound.into()) * 2, "{waited:?}");
    assert_eq!(claim_and_end_of(&h, *free).await.0, None, "the free run");
    assert_eq!(
        watched.series(MetricId::WorkflowStepsRecorded),
        vec![(Vec::new(), SampleValue::Counter(2))]
    );
    holder.batch_execute("COMMIT").await.expect("commit");
    stop(worker, h).await;
}

/// The wake-ups of the test below, each held by a session of its own.
const HELD_ONE_AFTER_THE_OTHER: u32 = 8;

/// The time from the end of one hold to the end of the next one: shorter than the first wait
/// of a release, so each release waits and then succeeds.
const HOLD: Duration = Duration::from_millis(800);

/// Each release waits for its session and then succeeds, 6.4 s together. The reconcile ends
/// at its one bound of 3 s all the same, and the next claim pass goes on with the rest.
#[tokio::test]
async fn releases_that_wait_and_then_succeed_end_at_the_one_bound_of_the_reconcile() {
    let mut h = fixture().await;
    let url = h.db.url().to_owned();
    h.pool = Arc::new(session_core_pool_for_test_url_with_timeout(
        &url,
        4,
        SHORT_BOUND_SECONDS,
    ));
    let worker = coordinator(&h).await;
    let mut held = Vec::new();
    for _ in 0..HELD_ONE_AFTER_THE_OTHER {
        let run = h.start_graph(FLOW, 1, b"{}").await;
        let wake_up = next_wake_up(&worker).await.expect("the wake-up");
        let _begun = begun_of(&h, &wake_up).await;
        let holder = h.db.connect().await;
        holder.batch_execute("BEGIN").await.expect("begin");
        let entries = holder
            .execute(
                "SELECT 1 FROM perennial.perennial_wake_up_queue \
                 WHERE workflow_run_id = $1 FOR UPDATE",
                &[&run],
            )
            .await
            .expect("the holder takes the entry");
        assert_eq!(entries, 1);
        held.push((run, holder));
    }
    let _older_request = worker.take_wake_up_claim_reconcile_needed();

    let began = Instant::now();
    let (runs, holders): (Vec<Uuid>, Vec<_>) = held.into_iter().unzip();
    let ends = (1..).zip(holders).map(|(number, holder)| async move {
        tokio::time::sleep_until((began + HOLD * number).into()).await;
        holder.batch_execute("COMMIT").await.expect("commit");
    });
    let holds = tokio::spawn(futures::future::join_all(ends));
    let _first = worker
        .reconcile_claimed_wake_ups_while_serving(HashSet::new())
        .await;
    let took = began.elapsed();
    let bound = Duration::from_secs(SHORT_BOUND_SECONDS.into());
    assert!(took < bound + HOLD, "{took:?}");
    assert_eq!(claim_and_end_of(&h, runs[0]).await.0, None, "the first run");
    let last = runs[runs.len() - 1];
    assert_ne!(claim_and_end_of(&h, last).await.0, None, "the last run");
    assert!(worker.take_wake_up_claim_reconcile_needed(), "the rest");

    let _all_committed = holds.await.expect("the holders end");
    let rest = worker
        .reconcile_claimed_wake_ups_while_serving(HashSet::new())
        .await
        .expect("no session holds a run");
    assert_eq!(rest.not_tried, 0);
    assert_eq!(claim_and_end_of(&h, last).await.0, None, "the last run");
    stop(worker, h).await;
}

/// The new primary gave the number of the worker to another process: the wake-ups of that
/// registration are not the ones of this worker. Neither the look after a reconnect of the
/// listener nor the stop releases one.
#[tokio::test]
async fn no_reconcile_releases_a_wake_up_of_another_registration_of_the_number() {
    let h = fixture().await;
    let worker = coordinator(&h).await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let wake_up = next_wake_up(&worker).await.expect("the wake-up");
    let _begun = begun_of(&h, &wake_up).await;
    let own = own_rule(&h).await;
    let _updated =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workers \
                 SET booted_at = booted_at + interval '1 microsecond' WHERE worker_id = $1",
                &[&h.ids.worker_id],
            )
            .await
            .expect("register the number again");

    let reconciled = worker
        .reconcile_claimed_wake_ups(&HashSet::new())
        .await
        .expect("the reconcile");
    assert_eq!(reconciled.released_unhosted, 0, "after a reconnect");
    let stopped = write_own_stop_past_lost_ends(&worker, own, ReleasesAtTheStop::MayTry).await;

    assert!(matches!(stopped, OwnStopWrite::NotMatched), "{stopped:?}");
    assert_eq!(
        claim_and_end_of(&h, run).await,
        (Some(h.ids.worker_id), None)
    );
    stop(worker, h).await;
}

/// A claim turn that gives back a wake-up of a version that the worker does
/// not serve logs one line with the version, and begins nothing.
#[tokio::test]
async fn a_released_wake_up_of_a_version_that_the_worker_does_not_serve_is_logged() {
    let h = fixture().await;
    let run = start_with_its_own_priority(&h).await;
    let version_id = h.read_run(run, None).await.run.workflow_version_id;
    let other_version = (i32::MAX, ExecutionMode::SharedAsync);
    let worker = coordinator_serving(
        &h,
        test_held_ends(),
        ClaimLimit::from_constant(1),
        RegisteredWorkflowVersions::from_ids([other_version]),
    )
    .await;
    let capture = LogCapture::new();
    let logged = {
        let _default = capture.set_default();
        assert!(next_wake_up(&worker).await.is_none());
        capture.lines_starting(
            tracing::Level::INFO,
            "the worker gave back wake-ups of workflow versions that it does not serve",
        )
    };
    let [line] = logged.as_slice() else {
        panic!("expected one line, got {logged:?}");
    };
    assert_eq!(
        line.field("version_ids"),
        Some(format!("[{version_id}]").as_str())
    );
    stop(worker, h).await;
}
