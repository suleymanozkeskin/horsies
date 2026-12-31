//! The claims of a worker whose build declares a task in another execution mode
//! than the build that sent its waiting runs, on PostgreSQL 18.2. A run keeps
//! the route of the build that sent it, and the worker claims that route
//! because it serves other tasks on it. A blocking body does not run on an async
//! seat:
//!
//! - with isolated children, the run moves to the `ISOLATED` route of its
//!   queue, and its first attempt begins there;
//! - with no isolated child, the worker releases the claim and skips the task
//!   on the route of the old mode only: a run on the route of its declared mode
//!   begins as before.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::cancel_router::LiveWakeUps;
use crate::worker::claim_pass::{BeginRoom, RegisteredTaskBodies, RegisteredWorkflowVersions};
use crate::worker::held_ends::test_held_ends_watched;
use crate::worker::recovery::ReaperPassOptions;
use crate::worker::relay::AppOutboxRelays;
use crate::worker::telemetry::WorkerTelemetry;
use crate::worker::worker::{
    ClaimedModes, WorkerClaimTurn, WorkerCoordinator, WorkerCoordinatorConfig,
};
use crate::worker_test_support::telemetry::{counted_series_of, WatchedTelemetry};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, TaskDeclaration, TaskOptionsSpec, TaskPlacement,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::UNHOSTED_OR_CODEC_RELEASE_DELAY;
use perennial_core_store::broker::claim_plan::ClaimPlan;
use perennial_core_store::broker::claims::ClaimRouteInput;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::pools::{
    open_pools_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::broker::registries::{
    register_worker, RegisteredIds, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use perennial_core_store::broker::terminalization::EndBatchOptions;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::registry::SampleValue;

/// The task of these tests. The build of the fixture declares it `SHARED_ASYNC`
/// on the `default` queue; the later build declares it `SHARED_THREAD` there.
const TASK: &str = "shared_task";

/// The store of the ends that a worker holds: no test here holds an end.
const HELD_SEATS: NonZeroUsize = NonZeroUsize::MIN;
const HELD_BYTES: ByteSize = ByteSize::from_bytes(4_096);

/// The priority of the sent runs: no other run has it, so a claim of another
/// route finds such a run only when the move wrote the priority of the route.
const PRIORITY: i16 = 7;

/// The state code of a waiting entry of the attempt queue.
const WAITING: i16 = 1;

/// The free seats of each kind of child in these tests.
const FREE_SEATS: usize = 4;

/// A run that a claim turn gives to a child: its id, its attempt number and the
/// mode of its seat.
type Dispatched = (Uuid, i16, ExecutionMode);

/// What a claim turn dispatches that gives no run to a child.
const NO_RUN: [Dispatched; 0] = [];

/// Sends one run of [`TASK`] by the registered declaration of now.
async fn sent(fx: &TaskSendFixture) -> Uuid {
    let mut item = TaskSendItem::new(TASK, fx.period_14d_class, b"{}".to_vec());
    item.priority = PRIORITY;
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let answer = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the task");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other @ SendItemOutcome::Replayed { .. } => panic!("expected Sent, got {other:?}"),
    }
}

/// Registers a worker of the later build, whose only task is [`TASK`] as a
/// blocking shared task.
async fn register_the_later_build(fx: &TaskSendFixture) -> RegisteredIds {
    let mut client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let request = RegistrationRequest {
        worker: WorkerIdentity {
            pid: 9002,
            hostname: "later-build-host".to_owned(),
            process_name: "perennial-worker".to_owned(),
            capabilities: vec![1, 2, 3],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 14 },
        }],
        error_codes: Vec::new(),
        queues: vec![QueueDeclaration {
            name: "default".to_owned(),
            priority: 50,
            permit_limit: None,
            stripe_count: None,
        }],
        run_limits: Vec::new(),
        tasks: vec![TaskDeclaration {
            name: TASK.to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "default".to_owned(),
                execution_mode: ExecutionMode::SharedThread,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
            published_value_names: Vec::new(),
        }],
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    };
    register_worker(&mut client, &request)
        .await
        .expect("the later build registers")
}

/// The attempt route of `mode` on the `default` queue, as `ids` registered it.
fn route_of(ids: &RegisteredIds, mode: ExecutionMode) -> ClaimRouteInput {
    let queue_id = ids.queues["default"];
    ClaimRouteInput {
        route_id: ids.attempt_routes[&(queue_id, mode)],
        queue_id,
        queue_priority: 50,
        execution_mode: mode,
    }
}

/// The coordinator of the worker `later` of the later build, which also claims
/// the `SHARED_ASYNC` route of the old build.
async fn coordinator_of(
    fx: &TaskSendFixture,
    later: &RegisteredIds,
    telemetry: WorkerTelemetry,
) -> WorkerCoordinator {
    let routes = vec![
        route_of(&fx.ids, ExecutionMode::SharedAsync),
        route_of(later, ExecutionMode::SharedThread),
        route_of(later, ExecutionMode::Isolated),
    ];
    coordinator_on(fx, later, routes, telemetry).await
}

/// The coordinator of the worker `later` of the later build, which claims
/// `routes`.
async fn coordinator_on(
    fx: &TaskSendFixture,
    later: &RegisteredIds,
    routes: Vec<ClaimRouteInput>,
    telemetry: WorkerTelemetry,
) -> WorkerCoordinator {
    let isolated_route = route_of(later, ExecutionMode::Isolated);
    WorkerCoordinator::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2)),
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 1)),
        StatementLog::Off,
        None,
        open_pools_for_test_url(fx.pool.url()),
        AppOutboxRelays::none(),
        WorkerCoordinatorConfig {
            registration: perennial_core_store::test_support::registries::registration_of(
                &fx.core,
                later.worker_id,
            )
            .await,
            routes,
            isolated_routes: HashMap::from([(isolated_route.queue_id, isolated_route.route_id)]),
            registered_bodies: RegisteredTaskBodies::from_ids([(
                later.task_names[TASK],
                ExecutionMode::SharedThread,
            )]),
            wake_up_routes: Vec::new(),
            registered_workflow_versions: RegisteredWorkflowVersions::default(),
            segment_limits: HashMap::new(),
            wake_up_policy: None,
            claim_limit: ClaimLimit::from_constant(4),
            claim_lease: Duration::from_secs(60),
            max_claim_renew_age: Duration::from_secs(180),
            end_batch_flushers: NonZeroUsize::MIN,
            end_batch_queue_capacity: 64,
            end_batch_options: EndBatchOptions::default(),
            held_ends: test_held_ends_watched(HELD_SEATS, HELD_BYTES, telemetry),
            owner_death_span: Duration::from_secs(30),
            reaper_options: ReaperPassOptions::default(),
            live_wake_ups: LiveWakeUps::default(),
        },
    )
}

/// The claims that the worker of `watched` gave back, by reason.
fn released_by_reason(watched: &WatchedTelemetry) -> Vec<(Vec<String>, SampleValue)> {
    counted_series_of(&watched.registry, MetricId::TaskClaimsReleased)
}

/// One claim turn over the routes of `mode` of a worker with the children of
/// `plan`, as the claim loop runs one for each budget.
async fn claim_on(
    coordinator: &WorkerCoordinator,
    mode: ExecutionMode,
    plan: ClaimPlan,
) -> WorkerClaimTurn {
    coordinator
        .run_claim_turn_of(
            &CancellationToken::new(),
            ClaimedModes::Only(&[mode]),
            NonZeroUsize::new(FREE_SEATS).expect("4 is not zero"),
            BeginRoom::for_plan(FREE_SEATS, FREE_SEATS, FREE_SEATS, plan),
        )
        .await
        .expect("the claim turn runs")
}

/// The runs that `turn` gives to a child.
fn dispatched(turn: &WorkerClaimTurn) -> Vec<Dispatched> {
    turn.ready_to_dispatch
        .iter()
        .map(|dispatchable| {
            let attempt = &dispatchable.attempt;
            (attempt.task_run_id, attempt.attempt, attempt.execution_mode)
        })
        .collect()
}

/// An entry of the attempt queue, as these tests read it.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
    state: i16,
    route_id: i32,
    claims: i16,
    is_due: bool,
}

async fn entry_of(client: &tokio_postgres::Client, run: Uuid) -> Entry {
    let row = client
        .query_one(
            "SELECT state, route_id, claims, due_at <= perennial.perennial_now() \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry stays");
    Entry {
        state: row.get(0),
        route_id: row.get(1),
        claims: row.get(2),
        is_due: row.get(3),
    }
}

/// The run waits on the route of the async seats, and the worker of the later
/// build has a blocking body for it. The run moves to the `ISOLATED` route of
/// its queue, due as before, and the next claim of the isolated children begins
/// its first attempt.
#[tokio::test]
async fn a_run_whose_new_body_does_not_fit_its_route_moves_to_the_isolated_route_and_begins_there()
{
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let run = sent(&fx).await;
    let later = register_the_later_build(&fx).await;
    let watched = WatchedTelemetry::new();
    let coordinator = coordinator_of(&fx, &later, watched.telemetry.clone()).await;
    let every_kind = ClaimPlan::for_children(1, 1, 1);

    let old_route = claim_on(&coordinator, ExecutionMode::SharedAsync, every_kind).await;

    assert_eq!(
        dispatched(&old_route),
        NO_RUN,
        "no async seat gets a run with a blocking body"
    );
    assert_eq!(old_route.moved_to_isolated_route, 1);
    assert_eq!(
        released_by_reason(&watched),
        vec![(
            vec!["moved_to_isolated_route".to_owned()],
            SampleValue::Counter(1)
        )]
    );
    assert_eq!(
        entry_of(&client, run).await,
        Entry {
            state: WAITING,
            route_id: route_of(&later, ExecutionMode::Isolated).route_id,
            claims: 1,
            is_due: true,
        }
    );

    let isolated = claim_on(&coordinator, ExecutionMode::Isolated, every_kind).await;

    assert_eq!(
        dispatched(&isolated),
        vec![(run, 1, ExecutionMode::Isolated)]
    );
}

/// The worker of the later build has no isolated child. It releases the old run
/// with the release delay and does not claim it again when it is due, but it
/// claims a new run of the same task on the route of its thread seats.
#[tokio::test]
async fn a_worker_with_no_isolated_child_skips_the_task_only_on_the_route_of_its_old_mode() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let old_run = sent(&fx).await;
    let later = register_the_later_build(&fx).await;
    let new_run = sent(&fx).await;
    let watched = WatchedTelemetry::new();
    let coordinator = coordinator_of(&fx, &later, watched.telemetry.clone()).await;
    let no_isolated = ClaimPlan::for_children(0, 1, 1);
    let old_route_id = route_of(&fx.ids, ExecutionMode::SharedAsync).route_id;
    let released = |is_due: bool| Entry {
        state: WAITING,
        route_id: old_route_id,
        claims: 1,
        is_due,
    };

    let first = claim_on(&coordinator, ExecutionMode::SharedAsync, no_isolated).await;

    assert_eq!(
        dispatched(&first),
        NO_RUN,
        "no async seat gets a run with a blocking body"
    );
    assert_eq!(first.moved_to_isolated_route, 0);
    assert_eq!(
        released_by_reason(&watched),
        vec![(vec!["no_seat".to_owned()], SampleValue::Counter(1))]
    );
    assert_eq!(entry_of(&client, old_run).await, released(false));

    let _now = fx.advance_clock(UNHOSTED_OR_CODEC_RELEASE_DELAY).await;
    let second = claim_on(&coordinator, ExecutionMode::SharedAsync, no_isolated).await;

    assert_eq!(dispatched(&second), NO_RUN);
    assert_eq!(
        entry_of(&client, old_run).await,
        released(true),
        "the claim of the old route skips the task"
    );

    let thread = claim_on(&coordinator, ExecutionMode::SharedThread, no_isolated).await;

    assert_eq!(
        dispatched(&thread),
        vec![(new_run, 1, ExecutionMode::SharedThread)],
        "the claim of the thread route takes the new run"
    );
}

/// The worker of the later build claims the routes that its registration gives
/// it, as a booted worker does, and no task of its build is an async one. The
/// waiting run of the old build begins on it all the same: the first round of
/// claims moves it to the `ISOLATED` route, and it begins there.
#[tokio::test]
async fn a_run_on_a_route_that_no_task_of_the_later_build_names_begins_on_a_worker_of_that_build() {
    let fx = TaskSendFixture::new().await;
    let run = sent(&fx).await;
    let later = register_the_later_build(&fx).await;
    let routes = later
        .attempt_routes
        .keys()
        .map(|&(_queue_id, mode)| route_of(&later, mode))
        .collect();
    let coordinator = coordinator_on(&fx, &later, routes, WorkerTelemetry::Off).await;
    let every_kind = ClaimPlan::for_children(1, 1, 1);

    let mut begun: Vec<Uuid> = Vec::new();
    for _round in 0..2 {
        for mode in ExecutionMode::ALL {
            let turn = claim_on(&coordinator, mode, every_kind).await;
            begun.extend(
                dispatched(&turn)
                    .into_iter()
                    .map(|(run, _attempt, _seat)| run),
            );
        }
    }

    assert_eq!(
        begun,
        vec![run],
        "the worker claims the route on which the run waits"
    );
}
