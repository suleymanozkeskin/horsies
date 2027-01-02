use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::*;
use crate::worker::liveness::{write_worker_beat, BeatOutcome};
use crate::worker::recovery::{
    run_reaper_pass, sweep_operational_tables, ReaperPassContext, ReaperPassMemory,
    ReaperPassOptions, ReaperRelayInputs, DEFAULT_OPERATIONAL_SWEEP_BATCH,
};
use perennial_core_db::db::{
    parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
    CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol, WorkDeadline,
};
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement, WorkflowDeclaration,
    WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_store::broker::worker_state::{
    write_worker_state_snapshot, HandlerChildSnapshotState, TelemetryState, WorkerStateSnapshot,
};
use perennial_core_store::test_support::TestDatabase;

fn core_pool_for(url: &str) -> CorePool {
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env)
        .expect("valid test url")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let plan = PoolPlan {
        role: PoolRole::WorkerProfile,
        sizing: PoolSizing::new(4, Reserve::NoReserve).expect("valid sizing"),
        checkout_wait: Duration::from_secs(5),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

fn minimal_worker_request(name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1001,
            hostname: "reaper-test-host".to_owned(),
            process_name: name.to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![],
        error_codes: vec![],
        queues: vec![],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 14,
            request_record_days: 10,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

fn full_worker_request(name: &str) -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 2002,
            hostname: "reaper-test-host".to_owned(),
            process_name: name.to_owned(),
            capabilities: vec![1, 2],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![
            RetentionClassDeclaration {
                family: RetentionFamily::Task,
                kind: RetentionKind::Period { days: 14 },
            },
            RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind: RetentionKind::Period { days: 14 },
            },
        ],
        error_codes: vec![],
        queues: vec![QueueDeclaration {
            name: "capped-q".to_owned(),
            priority: 50,
            permit_limit: Some(4),
            stripe_count: Some(2),
        }],
        run_limits: vec![],
        tasks: vec![TaskDeclaration {
            name: "task.reap".to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: "capped-q".to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
                retention: Some(RetentionKind::Period { days: 14 }),
            },
            options: TaskOptionsSpec::from_encoded(b"opts".to_vec()),
            published_value_names: vec![],
        }],
        workflows: vec![WorkflowDeclaration {
            name: "wf.reap".to_owned(),
            form: WorkflowForm::DurableFunction,
            signals: vec![],
            published_value_names: vec![],
        }],
        workflow_versions: vec![WorkflowVersionDeclaration {
            workflow_name: "wf.reap".to_owned(),
            body: WorkflowVersionBody::DurableFunction {
                segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                observed_definitions: vec![],
                sent_definitions: vec![],
            },
            version: 1,
            wake_up_queue: "capped-q".to_owned(),
            wake_up_priority: 50,
            execution_mode: ExecutionMode::SharedAsync,
            run_limit: None,
            run_deadline: perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
            run_hooks: vec![],
            step_definitions: vec![],
            signals: vec![],
            retention: Some(RetentionKind::Period { days: 14 }),
        }],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: Some(
                perennial_core_model::core::declarations::ClusterCapDeclaration {
                    limit: 6,
                    stripes: Some(2),
                },
            ),
            worker_snapshot_days: 7,
            incident_record_days: 14,
            request_record_days: 10,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// The longest time that a test waits for a session to wait for a lock.
const LOCK_WAIT_LIMIT: Duration = Duration::from_secs(20);

/// Returns once a session of the test database waits for a lock.
async fn until_a_session_waits_for_a_lock(client: &tokio_postgres::Client) {
    let started = Instant::now();
    loop {
        let waiting: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("read the waiting sessions")
            .get(0);
        if waiting > 0 {
            return;
        }
        assert!(
            started.elapsed() < LOCK_WAIT_LIMIT,
            "no session waited for a lock within {LOCK_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn attempt_state(client: &tokio_postgres::Client, task_run_id: Uuid) -> i16 {
    client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read the attempt entry")
        .get(0)
}

async fn worker_reaped_at(
    client: &tokio_postgres::Client,
    worker_id: i32,
) -> Option<DateTime<Utc>> {
    client
        .query_one(
            "SELECT reaped_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("read the worker")
        .get(0)
}

async fn declare_dead_by_hand(client: &tokio_postgres::Client, worker_id: i32) {
    let declared = client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("declare the worker dead");
    assert_eq!(declared, 1);
}

/// One attempt entry that the worker of `ids` holds in `state` (2 claimed, 3
/// begun), with no permit.
async fn held_attempt(
    client: &tokio_postgres::Client,
    ids: &perennial_core_store::broker::registries::RegisteredIds,
    state: i16,
) -> Uuid {
    let task_run_id = Uuid::new_v4();
    let route_id = ids.attempt_routes[&(ids.queues["capped-q"], ExecutionMode::Isolated)];
    let task_class = ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    }];
    let _inserted = client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue ( \
                 task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
                 lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
                 begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, \
                 run_limit_id, priority, state, attempt, claims, origin, suspect_count, \
                 stop_cause, retention_class_id, queue_stripe, cluster_stripe \
             ) VALUES ( \
                 $1, NULL, NULL, perennial.perennial_now(), NULL, \
                 perennial.perennial_now() + interval '60 seconds', perennial.perennial_now(), NULL, \
                 nextval('perennial.perennial_claim_generation'), NULL, \
                 CASE WHEN $6::smallint = 3 THEN perennial.perennial_now() END, NULL, NULL, $2, $3, $4, \
                 NULL, 50, $6::smallint, 1, 1, 1, 0, NULL, $5, NULL, NULL \
             )",
            &[
                &task_run_id,
                &route_id,
                &ids.worker_id,
                &ids.task_names["task.reap"],
                &task_class,
                &state,
            ],
        )
        .await
        .expect("insert a held attempt");
    task_run_id
}

/// The wake-up route of the workflow version of [`full_worker_request`].
fn wake_up_route(ids: &perennial_core_store::broker::registries::RegisteredIds) -> i32 {
    let version_id = ids.workflow_versions[&("wf.reap".to_owned(), 1)];
    ids.wake_up_routes[&(
        ids.queues["capped-q"],
        version_id,
        ExecutionMode::SharedAsync,
    )]
}

/// One claimed wake-up entry of the worker of `ids`, with no run row and no
/// permit.
async fn claimed_wake_up(
    client: &tokio_postgres::Client,
    ids: &perennial_core_store::broker::registries::RegisteredIds,
) -> Uuid {
    let workflow_run_id = Uuid::new_v4();
    let workflow_class = ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 14 },
    }];
    let _inserted = client
        .execute(
            "INSERT INTO perennial.perennial_wake_up_queue ( \
                 workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
                 parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
                 worker_id, run_limit_id, priority, state, retention_class_id, \
                 queue_stripe, cluster_stripe \
             ) VALUES ( \
                 $1, NULL, perennial.perennial_now(), NULL, perennial.perennial_now(), \
                 NULL, nextval('perennial.perennial_claim_generation'), NULL, NULL, $2, \
                 $3, NULL, 50, 2, $4, NULL, NULL \
             )",
            &[
                &workflow_run_id,
                &wake_up_route(ids),
                &ids.worker_id,
                &workflow_class,
            ],
        )
        .await
        .expect("insert a claimed wake-up");
    workflow_run_id
}

/// Makes the server refuse every update of the rows of `table` that match
/// `row` (a condition on `OLD`).
async fn refuse_updates(client: &tokio_postgres::Client, table: &str, row: &str) {
    client
        .batch_execute(&format!(
            "CREATE FUNCTION perennial.refuse_update() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'this row takes no update'; END $$; \
             CREATE TRIGGER refuse_update BEFORE UPDATE ON perennial.{table} \
             FOR EACH ROW WHEN ({row}) EXECUTE FUNCTION perennial.refuse_update()"
        ))
        .await
        .expect("install the refusing trigger");
}

/// The start time of the registrations of the tracker tests.
const BOOTED_AT: DateTime<Utc> = DateTime::UNIX_EPOCH;

/// The live worker `worker_id`, registered at [`BOOTED_AT`], with the beat count
/// `beat_count` and a death span of 10 s.
fn live(worker_id: i32, beat_count: i64) -> LiveWorker {
    LiveWorker {
        registration: WorkerRegistration {
            worker_id,
            booted_at: BOOTED_AT,
        },
        beat_count,
        death_span: Duration::from_secs(10),
    }
}

/// The worker number and the beat count of each stalled worker, in order.
fn pairs(stalled: Vec<StalledWorker>) -> Vec<(i32, i64)> {
    stalled
        .into_iter()
        .map(|worker| (worker.registration.worker_id, worker.beat_count))
        .collect()
}

/// The settings of the reaping worker play no part: a worker with slow beats is
/// healthy for its own span, and one with fast beats is dead after its own.
#[test]
fn each_worker_is_judged_by_the_death_span_that_it_registered() {
    let slow_beats = LiveWorker {
        death_span: Duration::from_secs(185),
        ..live(2, 5)
    };
    let fast_beats = live(3, 7);
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();
    let mut stalled_at = |seconds: u64| {
        let now = t0 + Duration::from_secs(seconds);
        pairs(tracker.observe_live_workers(&[live(1, 0), slow_beats, fast_beats], now, Some(1)))
    };
    assert_eq!(stalled_at(0), vec![]);
    assert_eq!(stalled_at(9), vec![]);
    assert_eq!(stalled_at(10), vec![(3, 7)]);
    assert_eq!(stalled_at(184), vec![(3, 7)]);
    assert_eq!(stalled_at(185), vec![(2, 5), (3, 7)]);
}

/// A failover can lose a registration and give its number to another process,
/// which starts at beat count 0 again. The tracker counts the silence of the new
/// registration from its own first reading.
#[test]
fn a_new_registration_under_a_number_starts_its_own_silence() {
    let lost = live(2, 0);
    let new = LiveWorker {
        registration: WorkerRegistration {
            worker_id: 2,
            booted_at: BOOTED_AT + chrono::TimeDelta::seconds(1),
        },
        ..lost
    };
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();
    let at = |seconds: u64| t0 + Duration::from_secs(seconds);

    assert!(tracker
        .observe_live_workers(&[lost], at(0), None)
        .is_empty());
    assert!(tracker
        .observe_live_workers(&[new], at(10), None)
        .is_empty());
    assert!(tracker
        .observe_live_workers(&[new], at(19), None)
        .is_empty());
    assert_eq!(
        tracker.observe_live_workers(&[new], at(20), None),
        vec![StalledWorker {
            registration: new.registration,
            beat_count: 0
        }]
    );
}

/// The start time of the registration of worker `worker_id`.
async fn booted_at_of(client: &tokio_postgres::Client, worker_id: i32) -> DateTime<Utc> {
    client
        .query_one(
            "SELECT booted_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("read the start time")
        .get(0)
}

/// The registration of worker `worker_id` is lost, and another process registers
/// with its number: another start time, and beat count 0 again.
async fn give_the_number_to_another_registration(client: &tokio_postgres::Client, worker_id: i32) {
    let changed = client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET booted_at = booted_at + interval '1 second', beat_count = 0 \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("give the number to another registration");
    assert_eq!(changed, 1);
}

/// A failover can give the number of a lost registration to another process. The
/// silence of the new one counts from its own first reading, not from the time
/// when the reaper first saw the lost one.
#[tokio::test]
async fn a_new_registration_with_the_number_of_a_lost_one_is_not_declared_dead_early() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let with_span = |name: &str| {
        let mut request = minimal_worker_request(name);
        request.worker.death_span = Duration::from_secs(10);
        request
    };
    let reaper = register_worker(&mut client, &with_span("reaper-of-a-given-number"))
        .await
        .expect("register the reaper");
    let peer = register_worker(&mut client, &with_span("peer-whose-registration-is-lost"))
        .await
        .expect("register the peer");
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();
    let itself = Some(reaper.worker_id);

    let first = declare_stalled_workers_dead(&pool, StatementLog::Off, &mut tracker, t0, itself)
        .await
        .expect("the first pass");
    assert!(first.is_empty(), "{first:?}");
    give_the_number_to_another_registration(&client, peer.worker_id).await;
    let at_the_span = declare_stalled_workers_dead(
        &pool,
        StatementLog::Off,
        &mut tracker,
        t0 + Duration::from_secs(11),
        itself,
    )
    .await
    .expect("the pass at the span of the lost registration");
    assert!(at_the_span.is_empty(), "{at_the_span:?}");
    let a_span_later = declare_stalled_workers_dead(
        &pool,
        StatementLog::Off,
        &mut tracker,
        t0 + Duration::from_secs(22),
        itself,
    )
    .await
    .expect("the pass a span after the new registration was first read");
    assert_eq!(
        a_span_later
            .iter()
            .map(|dead| dead.worker_id)
            .collect::<Vec<i32>>(),
        vec![peer.worker_id]
    );
}

/// The declaration names the registration that the reaper saw stand still: a
/// later registration with its number stays live.
#[tokio::test]
async fn the_declaration_of_a_lost_registration_leaves_the_new_one_live() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let peer = register_worker(
        &mut client,
        &minimal_worker_request("peer-with-a-given-number"),
    )
    .await
    .expect("register the peer");
    let lost = WorkerRegistration {
        worker_id: peer.worker_id,
        booted_at: booted_at_of(&client, peer.worker_id).await,
    };
    give_the_number_to_another_registration(&client, peer.worker_id).await;

    let declared = declare_dead(
        &pool,
        StatementLog::Off,
        StalledWorker {
            registration: lost,
            beat_count: 0,
        },
    )
    .await
    .expect("the declaration");

    assert_eq!(declared, None);
    let dead_at: Option<DateTime<Utc>> = client
        .query_one(
            "SELECT dead_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&peer.worker_id],
        )
        .await
        .expect("read the row")
        .get(0);
    assert_eq!(dead_at, None);
}

/// The span that a worker registered reaches the reaper through its row.
#[tokio::test]
async fn a_reaper_declares_a_peer_dead_after_the_span_of_the_peer_and_not_after_its_own() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let with_span = |name: &str, seconds: u64| {
        let mut request = minimal_worker_request(name);
        request.worker.death_span = Duration::from_secs(seconds);
        request
    };
    let reaper = register_worker(&mut client, &with_span("fast-reaper", 10))
        .await
        .expect("register the reaper");
    let slow = register_worker(&mut client, &with_span("slow-peer", 185))
        .await
        .expect("register the peer with slow beats");
    let fast = register_worker(&mut client, &with_span("fast-peer", 10))
        .await
        .expect("register the peer with fast beats");
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();
    let mut declared = Vec::new();
    for seconds in [0, 11, 184, 186] {
        let now = t0 + Duration::from_secs(seconds);
        let itself = Some(reaper.worker_id);
        let dead =
            declare_stalled_workers_dead(&pool, StatementLog::Off, &mut tracker, now, itself)
                .await
                .expect("the pass");
        declared.push(dead.iter().map(|one| one.worker_id).collect::<Vec<i32>>());
    }
    assert_eq!(
        declared,
        vec![vec![], vec![fast.worker_id], vec![], vec![slow.worker_id]]
    );
}

#[test]
fn owner_death_tracker_judges_strictly_on_local_monotonic_clock() {
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();

    // First observation never declares anyone dead; self worker (1) is excluded.
    assert!(tracker
        .observe_live_workers(&[live(1, 0), live(2, 5), live(3, 7)], t0, Some(1))
        .is_empty());
    assert_eq!(tracker.tracked_count(), 2);

    // Before death_span: nobody stalled.
    assert!(tracker
        .observe_live_workers(
            &[live(1, 0), live(2, 5), live(3, 8)],
            t0 + Duration::from_secs(9),
            Some(1)
        )
        .is_empty());

    // At t0 + 10s: worker 2 stayed at beat_count 5 for 10s (stalled);
    // worker 3 advanced to 8 at t0 + 9s so only 1s has elapsed.
    assert_eq!(
        pairs(tracker.observe_live_workers(
            &[live(1, 0), live(2, 5), live(3, 8)],
            t0 + Duration::from_secs(10),
            Some(1)
        )),
        vec![(2, 5)]
    );

    // Worker 2 leaves live set (declared dead) -> pruned automatically.
    assert!(tracker
        .observe_live_workers(
            &[live(1, 0), live(3, 8)],
            t0 + Duration::from_secs(12),
            Some(1)
        )
        .is_empty());
    assert_eq!(tracker.tracked_count(), 1);
}

#[tokio::test]
async fn advancing_beat_count_never_declared_dead_across_large_db_clock_jump() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());

    let peer = register_worker(&mut client, &minimal_worker_request("peer-live"))
        .await
        .expect("register peer");
    let reaper = register_worker(&mut client, &minimal_worker_request("reaper-self"))
        .await
        .expect("register reaper");

    // Override perennial_now() with a controllable test clock table.
    client
        .batch_execute(
            "CREATE TABLE perennial.perennial_test_clock (offset_by interval NOT NULL);
             INSERT INTO perennial.perennial_test_clock VALUES ('0 seconds'::interval);
             CREATE OR REPLACE FUNCTION perennial.perennial_now() RETURNS timestamptz
             LANGUAGE sql STABLE PARALLEL SAFE AS $$
                 SELECT now() + (SELECT offset_by FROM perennial.perennial_test_clock LIMIT 1)
             $$;",
        )
        .await
        .expect("install controllable perennial_now test clock");

    perennial_core_store::test_support::set_death_spans(db.url(), Duration::from_millis(300)).await;
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();

    let first = declare_stalled_workers_dead(
        &pool,
        StatementLog::Off,
        &mut tracker,
        t0,
        Some(reaper.worker_id),
    )
    .await
    .expect("first pass");
    assert!(first.is_empty());

    // Jump DB wall clock forward by +2 hours; peer writes beat_count = 1.
    client
        .execute(
            "UPDATE perennial.perennial_test_clock SET offset_by = interval '2 hours'",
            &[],
        )
        .await
        .expect("jump DB clock +2 hours");

    let beat1 = write_worker_beat(
        &pool,
        StatementLog::Off,
        perennial_core_store::test_support::registries::registration_of(&pool, peer.worker_id)
            .await,
        1,
        WorkDeadline::runner_beat(Duration::from_secs(5)),
    )
    .await
    .expect("peer beat 1");
    assert!(matches!(beat1, BeatOutcome::Alive { .. }));

    // Local monotonic time is past death_span from t0, yet beat_count advanced
    // (0 -> 1), so peer's observation timer resets and it is NOT declared dead.
    let second = declare_stalled_workers_dead(
        &pool,
        StatementLog::Off,
        &mut tracker,
        t0 + Duration::from_millis(500),
        Some(reaper.worker_id),
    )
    .await
    .expect("second pass");
    assert!(second.is_empty());

    // Jump DB clock backward by -1 hour; peer writes beat_count = 2.
    client
        .execute(
            "UPDATE perennial.perennial_test_clock SET offset_by = interval '1 hour'",
            &[],
        )
        .await
        .expect("step DB clock backward");
    let beat2 = write_worker_beat(
        &pool,
        StatementLog::Off,
        perennial_core_store::test_support::registries::registration_of(&pool, peer.worker_id)
            .await,
        2,
        WorkDeadline::runner_beat(Duration::from_secs(5)),
    )
    .await
    .expect("peer beat 2");
    assert!(matches!(beat2, BeatOutcome::Alive { .. }));

    let third = declare_stalled_workers_dead(
        &pool,
        StatementLog::Off,
        &mut tracker,
        t0 + Duration::from_millis(900),
        Some(reaper.worker_id),
    )
    .await
    .expect("third pass");
    assert!(third.is_empty());

    let dead_at: Option<DateTime<Utc>> = client
        .query_one(
            "SELECT dead_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&peer.worker_id],
        )
        .await
        .expect("read dead_at")
        .get(0);
    assert!(dead_at.is_none(), "live beating worker must stay alive");
}

#[tokio::test]
async fn stalled_worker_declared_dead_and_racing_beat_survives_cas() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());

    let stalled = register_worker(&mut client, &minimal_worker_request("stalled-peer"))
        .await
        .expect("register stalled worker");
    let racing = register_worker(&mut client, &minimal_worker_request("racing-peer"))
        .await
        .expect("register racing worker");

    perennial_core_store::test_support::set_death_spans(db.url(), Duration::from_millis(200)).await;
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();

    assert!(
        declare_stalled_workers_dead(&pool, StatementLog::Off, &mut tracker, t0, None)
            .await
            .expect("first observation")
            .is_empty()
    );

    // Racing worker writes beat_count = 1 before the CAS pass.
    let beat = write_worker_beat(
        &pool,
        StatementLog::Off,
        perennial_core_store::test_support::registries::registration_of(&pool, racing.worker_id)
            .await,
        1,
        WorkDeadline::runner_beat(Duration::from_secs(5)),
    )
    .await
    .expect("racing worker beats");
    assert!(matches!(beat, BeatOutcome::Alive { .. }));

    // Direct stale CAS at beat_count = 0 against racing worker must affect 0 rows.
    let stale_cas = client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1 AND dead_at IS NULL AND beat_count = $2",
            &[&racing.worker_id, &0_i64],
        )
        .await
        .expect("stale CAS");
    assert_eq!(stale_cas, 0);

    // Reaper pass past death_span declares ONLY the stalled worker dead.
    let declared = declare_stalled_workers_dead(
        &pool,
        StatementLog::Off,
        &mut tracker,
        t0 + Duration::from_millis(250),
        None,
    )
    .await
    .expect("declare stalled");
    assert_eq!(declared.len(), 1);
    assert_eq!(declared[0].worker_id, stalled.worker_id);
    assert_eq!(declared[0].stalled_beat_count, 0);

    let row = client
        .query_one(
            "SELECT alive_at, dead_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&stalled.worker_id],
        )
        .await
        .expect("read stalled row");
    let alive_at: DateTime<Utc> = row.get(0);
    let dead_at: Option<DateTime<Utc>> = row.get(1);
    assert!(dead_at.expect("dead_at set") >= alive_at);

    let racing_dead: Option<DateTime<Utc>> = client
        .query_one(
            "SELECT dead_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&racing.worker_id],
        )
        .await
        .expect("read racing row")
        .get(0);
    assert!(racing_dead.is_none(), "racing worker survived");
}

#[tokio::test]
async fn crash_resumable_reaping_releases_attempts_wake_ups_permits_and_workflow_versions() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());

    let ids = register_worker(&mut client, &full_worker_request("crash-reap-worker"))
        .await
        .expect("register full worker");
    let worker_id = ids.worker_id;
    let queue_id = ids.queues["capped-q"];
    let queue_pool_id = ids.queue_permit_pools["capped-q"];
    let cluster_pool_id = ids
        .cluster_permit_pool
        .expect("cluster permit pool created");
    let task_name_id = ids.task_names["task.reap"];
    let wf_version_id = ids.workflow_versions[&("wf.reap".to_owned(), 1)];
    let attempt_route_id = ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
    let wake_up_route_id =
        ids.wake_up_routes[&(queue_id, wf_version_id, ExecutionMode::SharedAsync)];
    let task_rc_id = ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    }];
    let wf_rc_id = ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 14 },
    }];

    // Confirm perennial_worker_workflow_versions has a row for this worker.
    let wv_before: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("count workflow versions")
        .get(0);
    assert_eq!(wv_before, 1);

    // Take 1 queue permit + 1 cluster permit for a claimed attempt (stripe 1),
    // and 1 queue permit + 1 cluster permit for a claimed wake-up (stripe 2).
    client
        .execute(
            "UPDATE perennial.perennial_queue_permit_stripes SET free = free - 1 \
             WHERE (pool_id = $1 AND stripe IN (1, 2)) OR (pool_id = $2 AND stripe IN (1, 2))",
            &[&queue_pool_id, &cluster_pool_id],
        )
        .await
        .expect("decrement permits for claimed entries");

    let task_run_id = Uuid::new_v4();
    let wf_run_id = Uuid::new_v4();

    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue ( \
                 task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
                 lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
                 begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, \
                 run_limit_id, priority, state, attempt, claims, origin, suspect_count, \
                 stop_cause, retention_class_id, queue_stripe, cluster_stripe \
             ) VALUES ( \
                 $1, NULL, NULL, perennial.perennial_now(), NULL, \
                 perennial.perennial_now() + interval '60 seconds', perennial.perennial_now(), NULL, \
                 nextval('perennial.perennial_claim_generation'), NULL, \
                 NULL, NULL, NULL, $2, $3, $4, \
                 NULL, 50, 2, 1, 1, 1, 0, \
                 NULL, $5, 1, 1 \
             )",
            &[
                &task_run_id,
                &attempt_route_id,
                &worker_id,
                &task_name_id,
                &task_rc_id,
            ],
        )
        .await
        .expect("seed claimed attempt");

    client
        .execute(
            "INSERT INTO perennial.perennial_wake_up_queue ( \
                 workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
                 parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
                 worker_id, run_limit_id, priority, state, retention_class_id, \
                 queue_stripe, cluster_stripe \
             ) VALUES ( \
                 $1, NULL, perennial.perennial_now(), NULL, perennial.perennial_now(), \
                 NULL, nextval('perennial.perennial_claim_generation'), NULL, NULL, $2, \
                 $3, NULL, 50, 2, $4, \
                 2, 2 \
             )",
            &[&wf_run_id, &wake_up_route_id, &worker_id, &wf_rc_id],
        )
        .await
        .expect("seed claimed wake-up");

    // Declare the worker dead so it enters perennial_workers_unreaped.
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("declare worker dead");

    // Pass 1 dies mid-reap: it released the claimed attempt, and the release of the wake-up waits for a session
    // that holds the entry when the pass is dropped.
    let holder = db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE",
            &[&wf_run_id],
        )
        .await
        .expect("hold the wake-up entry");
    tokio::select! {
        pass = reap_unreaped_workers(&pool, StatementLog::Off, ReapWorkersOptions::default(), None) => {
            panic!("the pass ended beside a held wake-up entry: {pass:?}")
        }
        () = until_a_session_waits_for_a_lock(&client) => {}
    }
    holder.batch_execute("ROLLBACK").await.expect("roll back");
    assert_eq!(attempt_state(&client, task_run_id).await, 1);
    assert_eq!(worker_reaped_at(&client, worker_id).await, None);

    // Workflow version rows must NOT be deleted before finalization.
    let wv_mid: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("count workflow versions mid-reap")
        .get(0);
    assert_eq!(wv_mid, 1);

    // Pass 2 resumes cleanly from perennial_workers_unreaped, releases the wake-up,
    // deletes perennial_worker_workflow_versions, and commits reaped_at.
    let pass2 = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        None,
    )
    .await
    .expect("reap pass 2");
    assert_eq!(pass2.workers.len(), 1);
    assert_eq!(pass2.workers[0].claimed_attempts_released, 0);
    assert_eq!(pass2.workers[0].claimed_wake_ups_released, 1);
    assert_eq!(pass2.workers[0].permits_returned, 2);
    assert_eq!(pass2.workers[0].workflow_versions_deleted, 1);
    assert!(pass2.workers[0].reaped_at.is_some());

    // Verify attempt returned to state 1 with all claim columns cleared.
    let attempt_row = client
        .query_one(
            "SELECT state, worker_id, claimed_at, claim_generation, lease_until, \
                    queue_stripe, cluster_stripe \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read released attempt");
    assert_eq!(attempt_row.get::<_, i16>(0), 1);
    assert_eq!(attempt_row.get::<_, Option<i32>>(1), None);
    assert_eq!(attempt_row.get::<_, Option<DateTime<Utc>>>(2), None);
    assert_eq!(attempt_row.get::<_, Option<i64>>(3), None);
    assert_eq!(attempt_row.get::<_, Option<DateTime<Utc>>>(4), None);
    assert_eq!(attempt_row.get::<_, Option<i16>>(5), None);
    assert_eq!(attempt_row.get::<_, Option<i16>>(6), None);

    // Verify wake-up returned to state 1 with all claim columns cleared.
    let wake_row = client
        .query_one(
            "SELECT state, worker_id, claimed_at, claim_generation, queue_stripe, cluster_stripe \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&wf_run_id],
        )
        .await
        .expect("read released wake-up");
    assert_eq!(wake_row.get::<_, i16>(0), 1);
    assert_eq!(wake_row.get::<_, Option<i32>>(1), None);
    assert_eq!(wake_row.get::<_, Option<DateTime<Utc>>>(2), None);
    assert_eq!(wake_row.get::<_, Option<i64>>(3), None);
    assert_eq!(wake_row.get::<_, Option<i16>>(4), None);
    assert_eq!(wake_row.get::<_, Option<i16>>(5), None);

    // Every permit stripe must be restored back to full capacity.
    let deficits: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_queue_permit_stripes WHERE free <> capacity",
            &[],
        )
        .await
        .expect("check permit stripes")
        .get(0);
    assert_eq!(deficits, 0);

    // Workflow versions deleted and reaped_at >= dead_at.
    let wv_after: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("count workflow versions after reap")
        .get(0);
    assert_eq!(wv_after, 0);

    let worker_row = client
        .query_one(
            "SELECT dead_at, reaped_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("read dead/reaped timestamps");
    let dead_at: DateTime<Utc> = worker_row.get(0);
    let reaped_at: DateTime<Utc> = worker_row.get(1);
    assert!(reaped_at >= dead_at);

    // Pass 3 is a complete no-op.
    let pass3 = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        None,
    )
    .await
    .expect("reap pass 3");
    assert!(pass3.workers.is_empty());
}

type SeenBegunAttempts = Arc<Mutex<Vec<(Uuid, i16, Option<i16>)>>>;

struct RecordingBegunReleaser {
    seen: SeenBegunAttempts,
}

impl DeadWorkerEntryReleaser for RecordingBegunReleaser {
    fn release_begun_attempts<'a>(
        &'a self,
        pool: &'a CorePool,
        log: StatementLog,
        worker_id: i32,
        entries: &'a [DeadWorkerBegunAttempt],
    ) -> Pin<Box<dyn Future<Output = Result<u64, BrokerError>> + Send + 'a>> {
        Box::pin(async move {
            let ids: Vec<Uuid> = entries.iter().map(|entry| entry.task_run_id).collect();
            {
                let mut seen = self.seen.lock().unwrap();
                for entry in entries {
                    seen.push((entry.task_run_id, entry.state, entry.stop_cause));
                }
            }
            static DELETE_BEGUN: TypedStatement = TypedStatement::new(
                "test_delete_begun_attempts",
                "DELETE FROM perennial.perennial_attempt_queue \
                 WHERE task_run_id = ANY($1) AND worker_id = $2",
                &[ParameterType::UuidArray, ParameterType::Int4],
            );
            let bound = DELETE_BEGUN.bind().value(&ids).value(&worker_id).finish();
            log.log(&DELETE_BEGUN);
            let deleted = pool
                .execute(
                    CheckoutClass::Reserved,
                    &bound,
                    pool.worker_parent_work_deadline(),
                )
                .await?;
            Ok(deleted)
        })
    }
}

#[tokio::test]
async fn dead_worker_entry_releaser_handles_begun_and_stop_requested_attempts() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());

    let ids = register_worker(&mut client, &full_worker_request("begun-reap-worker"))
        .await
        .expect("register worker");
    let worker_id = ids.worker_id;
    let queue_id = ids.queues["capped-q"];
    let task_name_id = ids.task_names["task.reap"];
    let attempt_route_id = ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
    let task_rc_id = ids.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    }];

    let begun_id = Uuid::new_v4();
    let stop_req_id = Uuid::new_v4();

    // Seed state = 3 (begun) and state = 5 (stop requested, stop_cause = 3).
    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue ( \
                 task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
                 lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
                 begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, \
                 run_limit_id, priority, state, attempt, claims, origin, suspect_count, \
                 stop_cause, retention_class_id, queue_stripe, cluster_stripe \
             ) VALUES \
             ($1, NULL, NULL, perennial.perennial_now(), NULL, perennial.perennial_now() + interval '60 seconds', \
              perennial.perennial_now(), NULL, nextval('perennial.perennial_claim_generation'), NULL, perennial.perennial_now(), \
              NULL, NULL, $3, $4, $5, NULL, 50, 3, 1, 1, 1, 0, NULL, $6, NULL, NULL), \
             ($2, NULL, NULL, perennial.perennial_now(), NULL, perennial.perennial_now() + interval '60 seconds', \
              perennial.perennial_now(), NULL, nextval('perennial.perennial_claim_generation'), NULL, perennial.perennial_now(), \
              perennial.perennial_now(), NULL, $3, $4, $5, NULL, 50, 5, 1, 1, 1, 0, 3, $6, NULL, NULL)",
            &[
                &begun_id,
                &stop_req_id,
                &attempt_route_id,
                &worker_id,
                &task_name_id,
                &task_rc_id,
            ],
        )
        .await
        .expect("seed begun and stop-requested attempts");

    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("mark worker dead");

    // Without a hook, reaped_at MUST remain NULL because entries remain.
    let pass_without_hook = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        None,
    )
    .await
    .expect("pass without hook");
    assert_eq!(pass_without_hook.workers.len(), 1);
    assert_eq!(pass_without_hook.workers[0].reaped_at, None);

    // With the hook attached, both begun/stop-requested entries are handed off and reaped_at commits.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook = RecordingBegunReleaser {
        seen: Arc::clone(&seen),
    };
    let pass_with_hook = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&hook),
    )
    .await
    .expect("pass with hook");
    assert_eq!(pass_with_hook.workers.len(), 1);
    assert_eq!(pass_with_hook.workers[0].begun_attempts_handled, 2);
    assert!(pass_with_hook.workers[0].reaped_at.is_some());

    let seen_entries = seen.lock().unwrap();
    assert_eq!(seen_entries.len(), 2);
    assert!(seen_entries.contains(&(begun_id, 3, None)));
    assert!(seen_entries.contains(&(stop_req_id, 5, Some(3))));
}

#[tokio::test]
async fn a_declaration_that_fails_does_not_stop_the_next_one() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let refused = register_worker(&mut client, &minimal_worker_request("refused-peer"))
        .await
        .expect("register the first peer");
    let next = register_worker(&mut client, &minimal_worker_request("next-peer"))
        .await
        .expect("register the second peer");
    assert!(refused.worker_id < next.worker_id);
    let row = format!("OLD.worker_id = {}", refused.worker_id);
    perennial_core_store::test_support::set_death_spans(db.url(), Duration::from_millis(200)).await;
    refuse_updates(&client, "perennial_workers", &row).await;
    let mut tracker = OwnerDeathTracker::new();
    let first_read = Instant::now();
    let none_yet =
        declare_stalled_workers_dead(&pool, StatementLog::Off, &mut tracker, first_read, None)
            .await
            .expect("the first read");
    assert!(none_yet.is_empty());

    let second_read = first_read + Duration::from_millis(250);
    let declared =
        declare_stalled_workers_dead(&pool, StatementLog::Off, &mut tracker, second_read, None)
            .await;

    let dead_at: Option<DateTime<Utc>> = client
        .query_one(
            "SELECT dead_at FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&next.worker_id],
        )
        .await
        .expect("read the second peer")
        .get(0);
    assert!(
        dead_at.is_some(),
        "the stalled peer after the refused one is declared dead"
    );
    assert!(
        declared.is_err(),
        "the pass reports the refused declaration"
    );
}

#[tokio::test]
async fn a_release_that_fails_stops_no_other_release_of_its_worker_and_no_other_worker() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let failing = register_worker(&mut client, &full_worker_request("failing-reap"))
        .await
        .expect("register the first worker");
    let next = register_worker(&mut client, &full_worker_request("next-reap"))
        .await
        .expect("register the second worker");
    assert!(failing.worker_id < next.worker_id);
    let refused = held_attempt(&client, &failing, 2).await;
    let _begun = held_attempt(&client, &failing, 3).await;
    let _wake_up = claimed_wake_up(&client, &failing).await;
    let kept = held_attempt(&client, &next, 2).await;
    let row = format!("OLD.task_run_id = '{refused}'");
    refuse_updates(&client, "perennial_attempt_queue", &row).await;
    declare_dead_by_hand(&client, failing.worker_id).await;
    declare_dead_by_hand(&client, next.worker_id).await;
    let hook = RecordingBegunReleaser {
        seen: Arc::new(Mutex::new(Vec::new())),
    };

    let report = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&hook),
    )
    .await
    .expect("a release that fails does not end the pass");

    let [first, second] = report.workers.as_slice() else {
        panic!("two dead workers, got {report:?}");
    };
    assert_eq!(first.worker_id, failing.worker_id);
    assert_eq!(first.claimed_attempts_released, 0);
    assert_eq!(first.begun_attempts_handled, 1);
    assert_eq!(first.claimed_wake_ups_released, 1);
    assert_eq!(first.reaped_at, None, "it still holds the refused entry");
    assert_eq!(second.claimed_attempts_released, 1);
    assert!(second.reaped_at.is_some());
    assert_eq!(attempt_state(&client, refused).await, 2);
    assert_eq!(attempt_state(&client, kept).await, 1);
    assert_eq!(report.failed_releases.count(), 1);
    let named = report.failed_releases.first().expect("the failed release");
    assert_eq!(named.worker_id, failing.worker_id);
    assert!(
        named.cause.starts_with("the claimed attempts: "),
        "got {}",
        named.cause
    );
}

/// A hook that ends no batch with the attempt of `refused` in it.
struct RefusingBegunReleaser {
    refused: Uuid,
    others: RecordingBegunReleaser,
}

impl DeadWorkerEntryReleaser for RefusingBegunReleaser {
    fn release_begun_attempts<'a>(
        &'a self,
        pool: &'a CorePool,
        log: StatementLog,
        worker_id: i32,
        entries: &'a [DeadWorkerBegunAttempt],
    ) -> Pin<Box<dyn Future<Output = Result<u64, BrokerError>> + Send + 'a>> {
        match entries
            .iter()
            .any(|entry| entry.task_run_id == self.refused)
        {
            true => Box::pin(async {
                Err::<u64, _>(BrokerError::TerminalizationContract(
                    ContractBreach::impossible("the end of a task run", "no end is accepted"),
                ))
            }),
            false => self
                .others
                .release_begun_attempts(pool, log, worker_id, entries),
        }
    }
}

#[tokio::test]
async fn a_begun_attempt_whose_end_is_refused_keeps_no_other_attempt_begun() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let ids = register_worker(&mut client, &full_worker_request("refused-end"))
        .await
        .expect("register the worker");
    let mut begun = Vec::new();
    for _ in 0..3 {
        begun.push(held_attempt(&client, &ids, 3).await);
    }
    declare_dead_by_hand(&client, ids.worker_id).await;
    let hook = RefusingBegunReleaser {
        refused: begun[0],
        others: RecordingBegunReleaser {
            seen: Arc::new(Mutex::new(Vec::new())),
        },
    };

    let report = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&hook),
    )
    .await
    .expect("an end that is refused does not end the pass");

    assert_eq!(report.total_begun_attempts_handled(), 2);
    assert_eq!(attempt_state(&client, begun[0]).await, 3);
    assert_eq!(report.failed_releases.count(), 1);
    let named = report.failed_releases.first().expect("the refused end");
    assert!(
        named.cause.contains(&begun[0].to_string()),
        "got {}",
        named.cause
    );
    assert_eq!(worker_reaped_at(&client, ids.worker_id).await, None);
}

#[tokio::test]
async fn one_pass_reaps_every_entry_of_every_dead_worker_whatever_the_size_of_a_read() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let mut workers = Vec::new();
    for name in ["reap-a", "reap-b", "reap-c"] {
        let ids = register_worker(&mut client, &full_worker_request(name))
            .await
            .expect("register a worker");
        for _ in 0..5 {
            let _claimed = held_attempt(&client, &ids, 2).await;
            let _begun = held_attempt(&client, &ids, 3).await;
            let _wake_up = claimed_wake_up(&client, &ids).await;
        }
        workers.push(ids.worker_id);
    }
    for &worker_id in &workers {
        declare_dead_by_hand(&client, worker_id).await;
    }
    let hook = RecordingBegunReleaser {
        seen: Arc::new(Mutex::new(Vec::new())),
    };

    let report = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions {
            max_workers_per_read: 1,
            max_entries_per_step: 2,
        },
        Some(&hook),
    )
    .await
    .expect("the pass");

    assert_eq!(report.total_claimed_attempts_released(), 15);
    assert_eq!(report.total_begun_attempts_handled(), 15);
    assert_eq!(report.total_claimed_wake_ups_released(), 15);
    assert_eq!(report.total_reaped_workers(), 3);
    let reaped: Vec<i32> = report
        .workers
        .iter()
        .map(|outcome| outcome.worker_id)
        .collect();
    assert_eq!(reaped, workers);
}

#[tokio::test]
async fn the_reap_owes_one_notice_for_each_route_whose_entries_wait_again() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let ids = register_worker(&mut client, &full_worker_request("owed-notices"))
        .await
        .expect("register the worker");
    for _ in 0..3 {
        let _claimed = held_attempt(&client, &ids, 2).await;
    }
    let _wake_up = claimed_wake_up(&client, &ids).await;
    declare_dead_by_hand(&client, ids.worker_id).await;

    let report = reap_unreaped_workers(
        &pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        None,
    )
    .await
    .expect("the pass");

    assert_eq!(report.total_claimed_attempts_released(), 3);
    assert_eq!(report.total_claimed_wake_ups_released(), 1);
    let owed: Vec<String> = client
        .query(
            "SELECT channel FROM perennial.perennial_notice_outbox \
             WHERE starts_with(channel, 'perennial_route_') ORDER BY id",
            &[],
        )
        .await
        .expect("read the owed notices")
        .iter()
        .map(|row| row.get(0))
        .collect();
    let attempt_route = ids.attempt_routes[&(ids.queues["capped-q"], ExecutionMode::Isolated)];
    assert_eq!(
        owed,
        vec![
            format!("perennial_route_{attempt_route}"),
            format!("perennial_route_{}", wake_up_route(&ids)),
        ],
        "the claimers of a released route are woken"
    );
}

/// Runs the death declaration and the reap of a reaper pass, and no later step
/// of it.
async fn run_worker_steps_alone(
    context: ReaperPassContext<'_>,
    memory: &mut ReaperPassMemory,
    now: Instant,
    options: &ReaperPassOptions,
) -> crate::worker::recovery::ReaperPassReport {
    let mut run = crate::worker::recovery::PassRun {
        stop: context.stop,
        report: crate::worker::recovery::ReaperPassReport::default(),
    };
    crate::worker::recovery::run_worker_steps(&context, memory, now, options, &mut run).await;
    run.report
}

#[tokio::test]
async fn a_release_that_fails_is_the_failed_reap_step_of_its_pass() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let releaser = crate::worker::recovery::TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(db.url()),
    );
    let ids = register_worker(&mut client, &full_worker_request("failed-step"))
        .await
        .expect("register the worker");
    let refused = held_attempt(&client, &ids, 2).await;
    let row = format!("OLD.task_run_id = '{refused}'");
    refuse_updates(&client, "perennial_attempt_queue", &row).await;
    declare_dead_by_hand(&client, ids.worker_id).await;
    let mut memory = ReaperPassMemory::new();

    let report = run_worker_steps_alone(
        ReaperPassContext {
            main_pool: &pool,
            session_pool: &pool,
            log: StatementLog::Off,
            self_worker_id: None,
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &CancellationToken::new(),
        },
        &mut memory,
        Instant::now(),
        &ReaperPassOptions::default(),
    )
    .await;

    let failures = report.failures();
    let [failure] = failures.as_slice() else {
        panic!("one step failed, got {failures:?}");
    };
    assert_eq!(
        failure.step,
        crate::worker::recovery::RecoveryStep::ReapDeadWorkers
    );
    let names = format!(
        "failed releases of dead workers: 1; the first, of worker {}: the claimed attempts: ",
        ids.worker_id
    );
    assert!(failure.cause.starts_with(&names), "got {}", failure.cause);
}

/// The longest time in which a cut pass must end. The release that the pass
/// waits for keeps it for a whole beat interval otherwise.
const CUT_PASS_LIMIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn the_worker_stop_cuts_a_reap_that_waits_for_a_held_entry() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let releaser = crate::worker::recovery::TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(db.url()),
    );
    let ids = register_worker(&mut client, &full_worker_request("cut-reap"))
        .await
        .expect("register the worker");
    let wake_up = claimed_wake_up(&client, &ids).await;
    declare_dead_by_hand(&client, ids.worker_id).await;
    let holder = db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE",
            &[&wake_up],
        )
        .await
        .expect("hold the wake-up entry");
    let stop = CancellationToken::new();
    let mut memory = ReaperPassMemory::new();
    let options = ReaperPassOptions::default();
    let context = ReaperPassContext {
        main_pool: &pool,
        session_pool: &pool,
        log: StatementLog::Off,
        self_worker_id: None,
        release_hook: &releaser,
        relay_inputs: ReaperRelayInputs { codec: None },
        stop: &stop,
    };
    // The pass that finds the worker dead leaves its wake-up; the pass after the
    // settle span releases it.
    let _first = run_worker_steps_alone(context, &mut memory, Instant::now(), &options).await;
    let after_the_settle_span = Instant::now() + TEST_SETTLE_SPAN + Duration::from_secs(1);
    let pass = run_worker_steps_alone(context, &mut memory, after_the_settle_span, &options);

    let (report, ()) = tokio::join!(tokio::time::timeout(CUT_PASS_LIMIT, pass), async {
        until_a_session_waits_for_a_lock(&client).await;
        stop.cancel();
    });
    holder.batch_execute("ROLLBACK").await.expect("roll back");

    let report = report.expect("the stop cuts the pass");
    assert_eq!(
        report.end,
        crate::worker::recovery::PassEnd::StoppedByWorker
    );
    assert_eq!(worker_reaped_at(&client, ids.worker_id).await, None);
}

#[tokio::test]
async fn sweep_operational_tables_prunes_all_five_tables_and_keeps_sweep_marks_monotonic() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());

    // worker_snapshot_days = 7, incident_record_days = 14, request_record_days = 10.
    let ids = register_worker(&mut client, &minimal_worker_request("sweep-worker"))
        .await
        .expect("register worker");
    let worker_id = ids.worker_id;

    let now = Utc::now();
    let old_20d = now - chrono::Duration::days(20);
    let old_40d = now - chrono::Duration::days(40);
    let recent_1d = now - chrono::Duration::days(1);

    // 1. perennial_worker_states: 1 old (20d > 7d) + 1 recent (1d)
    let make_snap = |ts: DateTime<Utc>| WorkerStateSnapshot {
        worker_id,
        snapshot_at: Some(ts),
        worker_started_at: old_40d,
        memory_bytes: Some(1_024),
        children_memory_bytes: None,
        pid: 1001,
        cpu_millicores: Some(100),
        children_cpu_millicores: Some(200),
        attempts_running: 0,
        attempts_claimed: 0,
        wake_ups_running: 0,
        seats_isolated: 1,
        seats_shared_async: 0,
        seats_shared_thread: 0,
        seats_down: 0,
        child_process_count: 0,
        tasks_without_body_count: 0,
        telemetry_state: TelemetryState::Off,
        handler_child_state: HandlerChildSnapshotState::Off,
        queue_ids: vec![],
        children: vec![],
        tasks_without_body: vec![],
        hostname: "sweep-host".to_owned(),
        profile_name: None,
        app_databases_without_listen: vec![],
    };
    write_worker_state_snapshot(&pool, StatementLog::Off, &make_snap(old_20d))
        .await
        .expect("insert old worker state");
    write_worker_state_snapshot(&pool, StatementLog::Off, &make_snap(recent_1d))
        .await
        .expect("insert recent worker state");

    // 2. perennial_child_process_incidents: 1 old (20d > 14d) + 1 recent (1d)
    let suspects: &[u8] = b"suspect-group";
    client
        .execute(
            "INSERT INTO perennial.perennial_child_process_incidents ( \
                 incident_id, at, worker_id, exit_value, execution_mode, exit_kind, \
                 suspect_count, suspects \
             ) VALUES \
             (nextval('perennial.perennial_child_process_incident_id'), $1, $3, 9, 2, 1, 2, $4), \
             (nextval('perennial.perennial_child_process_incident_id'), $2, $3, 9, 2, 1, 2, $4)",
            &[&old_20d, &recent_1d, &worker_id, &suspects],
        )
        .await
        .expect("seed child process incidents");

    // 3. perennial_caller_commands: 1 old applied (20d > 10d), 1 recent applied (1d),
    //    plus 1 old queued (state = 1, applied_at IS NULL) that must NOT be deleted.
    let old_cc = Uuid::new_v4();
    let recent_cc = Uuid::new_v4();
    let queued_cc = Uuid::new_v4();
    let payload: &[u8] = b"queued-cmd";
    client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands ( \
                 command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail \
             ) VALUES \
             ($1, $4, $4, 1, 2, 1, NULL, NULL), \
             ($2, $5, $5, 1, 2, 1, NULL, NULL), \
             ($3, $4, NULL, 1, 1, NULL, $6, NULL)",
            &[
                &old_cc, &recent_cc, &queued_cc, &old_20d, &recent_1d, &payload,
            ],
        )
        .await
        .expect("seed caller commands");

    // 4. perennial_operator_commands: 1 old (20d > 10d) + 1 recent (1d)
    let old_oc = Uuid::new_v4();
    let recent_oc = Uuid::new_v4();
    client
        .execute(
            "INSERT INTO perennial.perennial_operator_commands ( \
                 command_id, subject_id, issued_by_run_id, applied_at, subject_number, \
                 issued_by_step_seq, kind, answer, answer_detail, operator_reason \
             ) VALUES \
             ($1, NULL, NULL, $3, $5, NULL, 13, 1, NULL, 'old drain'), \
             ($2, NULL, NULL, $4, $5, NULL, 13, 1, NULL, 'recent drain')",
            &[&old_oc, &recent_oc, &old_20d, &recent_1d, &worker_id],
        )
        .await
        .expect("seed operator commands");

    // 5. perennial_schedule_fire_refusals: 1 old (40d > 30d) + 1 recent (1d)
    client
        .execute(
            "INSERT INTO perennial.perennial_schedule_names (schedule_name_id, name) VALUES (1, 'sched.sweep')",
            &[],
        )
        .await
        .expect("seed schedule name");
    client
        .execute(
            "INSERT INTO perennial.perennial_schedule_fire_refusals ( \
                 fire_time, refused_at, schedule_name_id, skipped_before, refusal_cause \
             ) VALUES \
             ($1, $1, 1, 0, 2), \
             ($2, $2, 1, 0, 2)",
            &[&old_40d, &recent_1d],
        )
        .await
        .expect("seed schedule fire refusals");

    let report =
        sweep_operational_tables(&pool, StatementLog::Off, DEFAULT_OPERATIONAL_SWEEP_BATCH)
            .await
            .expect("sweep operational tables");

    // guarantee: L9
    assert_eq!(report.worker_states_deleted, 1);
    assert_eq!(report.child_incidents_deleted, 1);
    assert_eq!(report.caller_commands_deleted, 1);
    assert_eq!(report.operator_commands_deleted, 1);
    assert_eq!(report.schedule_fire_refusals_deleted, 1);

    let mark1 = report
        .caller_commands_sweep_mark
        .expect("caller commands sweep mark set");
    let mark2 = report
        .operator_commands_sweep_mark
        .expect("operator commands sweep mark set");
    assert!(mark1 > old_20d);
    assert!(mark2 > old_20d);

    // Queued caller command (applied_at IS NULL) must still exist alongside recent applied.
    let remaining_cc: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_caller_commands",
            &[],
        )
        .await
        .expect("count remaining caller commands")
        .get(0);
    assert_eq!(remaining_cc, 2);

    // Raising request_record_days to 365 produces an older cutoff, yet
    // perennial_sweep_marks.deleted_below MUST stay monotonic (never decrease).
    client
        .execute(
            "UPDATE perennial.perennial_cluster_settings SET request_record_days = 365",
            &[],
        )
        .await
        .expect("raise request_record_days");

    let report2 =
        sweep_operational_tables(&pool, StatementLog::Off, DEFAULT_OPERATIONAL_SWEEP_BATCH)
            .await
            .expect("second sweep");
    assert_eq!(report2.caller_commands_deleted, 0);
    assert_eq!(report2.operator_commands_deleted, 0);
    assert!(report2.caller_commands_sweep_mark.unwrap() >= mark1);
    assert!(report2.operator_commands_sweep_mark.unwrap() >= mark2);
}

#[tokio::test]
async fn run_reaper_pass_combines_death_declaration_reaping_partitions_and_sweeps() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let releaser = crate::worker::recovery::TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(db.url()),
    );

    let peer = register_worker(&mut client, &full_worker_request("peer-to-reap"))
        .await
        .expect("register peer");
    let self_worker = register_worker(&mut client, &minimal_worker_request("reaper-runner"))
        .await
        .expect("register self");

    let queue_id = peer.queues["capped-q"];
    let task_name_id = peer.task_names["task.reap"];
    let route_id = peer.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
    let task_rc_id = peer.retention_classes[&RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    }];

    let task_run_id = Uuid::new_v4();
    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue ( \
                 task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
                 lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
                 begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, \
                 run_limit_id, priority, state, attempt, claims, origin, suspect_count, \
                 stop_cause, retention_class_id, queue_stripe, cluster_stripe \
             ) VALUES ( \
                 $1, NULL, NULL, perennial.perennial_now(), NULL, \
                 perennial.perennial_now() + interval '60 seconds', perennial.perennial_now(), NULL, \
                 nextval('perennial.perennial_claim_generation'), NULL, \
                 NULL, NULL, NULL, $2, $3, $4, \
                 NULL, 50, 2, 1, 1, 1, 0, \
                 NULL, $5, NULL, NULL \
             )",
            &[
                &task_run_id,
                &route_id,
                &peer.worker_id,
                &task_name_id,
                &task_rc_id,
            ],
        )
        .await
        .expect("seed claimed attempt");

    perennial_core_store::test_support::set_death_spans(db.url(), Duration::from_millis(100)).await;
    let mut memory = ReaperPassMemory::new();
    let t0 = Instant::now();
    let options = ReaperPassOptions::default();

    // First pass observes peer and initializes partition maintenance.
    let pass1 = run_reaper_pass(
        ReaperPassContext {
            main_pool: &pool,
            session_pool: &pool,
            log: StatementLog::Off,
            self_worker_id: Some(self_worker.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &CancellationToken::new(),
        },
        &mut memory,
        t0,
        &options,
    )
    .await
    .expect_no_failed_step();
    assert!(pass1.declared_dead.expect_done().is_empty());
    assert!(pass1.reaped.expect_done().workers.is_empty());
    assert!(pass1.partition_maintenance.is_done());

    // Second pass past death_span declares peer dead and reaps it in the same pass!
    let pass2 = run_reaper_pass(
        ReaperPassContext {
            main_pool: &pool,
            session_pool: &pool,
            log: StatementLog::Off,
            self_worker_id: Some(self_worker.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &CancellationToken::new(),
        },
        &mut memory,
        t0 + Duration::from_millis(150),
        &options,
    )
    .await
    .expect_no_failed_step();
    assert_eq!(pass2.declared_dead.expect_done().len(), 1);
    assert_eq!(
        pass2.declared_dead.expect_done()[0].worker_id,
        peer.worker_id
    );
    assert_eq!(pass2.reaped.expect_done().total_reaped_workers(), 1);
    assert_eq!(
        pass2.reaped.expect_done().total_claimed_attempts_released(),
        1
    );
    assert!(pass2.partition_maintenance.is_done());
}

/// One reaper pass at `now` on `pool`; returns its purge step outcome.
async fn purge_outcome_of_a_pass(
    pool: &CorePool,
    releaser: &crate::worker::recovery::TaskEndDeadWorkerReleaser,
    memory: &mut ReaperPassMemory,
    worker_id: i32,
    now: Instant,
    options: &ReaperPassOptions,
) -> crate::worker::recovery::StepOutcome<
    perennial_core_store::history::purge::PurgePassReport,
    perennial_core_store::history::errors::HistoryError,
> {
    run_reaper_pass(
        ReaperPassContext {
            main_pool: pool,
            session_pool: pool,
            log: StatementLog::Off,
            self_worker_id: Some(worker_id),
            release_hook: releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &CancellationToken::new(),
        },
        memory,
        now,
        options,
    )
    .await
    .expect_no_failed_step()
    .purge
}

/// The purge step of the reaper pass runs once in its interval on the
/// monotonic clock of the worker (`Done`), reports `NotDue` inside the
/// interval, and reports `Off` when disabled.
#[tokio::test]
async fn the_purge_step_runs_once_in_its_interval_and_its_report_is_in_the_pass_report() {
    use crate::worker::recovery::StepOutcome;

    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let releaser = crate::worker::recovery::TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(db.url()),
    );
    let me = register_worker(&mut client, &minimal_worker_request("purge-step"))
        .await
        .expect("register the worker");

    let mut memory = ReaperPassMemory::new();
    let options = ReaperPassOptions::default();
    let t0 = Instant::now();
    let every = options.purge_every;
    let off = ReaperPassOptions {
        run_purge: false,
        ..options
    };

    let first = purge_outcome_of_a_pass(&pool, &releaser, &mut memory, me.worker_id, t0, &options);
    assert!(
        matches!(first.await, StepOutcome::Done(_)),
        "the first pass"
    );
    let inside = purge_outcome_of_a_pass(
        &pool,
        &releaser,
        &mut memory,
        me.worker_id,
        t0 + every / 2,
        &options,
    );
    assert!(
        matches!(inside.await, StepOutcome::NotDue),
        "inside the interval"
    );
    let at = purge_outcome_of_a_pass(
        &pool,
        &releaser,
        &mut memory,
        me.worker_id,
        t0 + every,
        &options,
    );
    assert!(matches!(at.await, StepOutcome::Done(_)), "at the interval");
    let stepless = purge_outcome_of_a_pass(
        &pool,
        &releaser,
        &mut memory,
        me.worker_id,
        t0 + every * 3,
        &off,
    );
    assert!(
        matches!(stepless.await, StepOutcome::Off),
        "with the step off"
    );
}

#[test]
fn owner_death_tracker_clears_observations_past_max_tracked_workers_and_delays_judgement() {
    let mut tracker = OwnerDeathTracker::new();
    let t0 = Instant::now();
    // 50,001 workers: observed.len() + live_ids.len() = 100,002 > MAX_TRACKED_WORKERS (100,000).
    let half_plus_one = (MAX_TRACKED_WORKERS / 2) + 1;
    let with_30_s = |worker_id: i32| LiveWorker {
        death_span: Duration::from_secs(30),
        ..live(worker_id, 10)
    };
    let every_worker: Vec<LiveWorker> = (1..=i32::try_from(half_plus_one).expect("fits i32"))
        .map(with_30_s)
        .collect();

    assert!(tracker
        .observe_live_workers(&every_worker, t0, None)
        .is_empty());
    assert_eq!(tracker.tracked_count(), half_plus_one);

    // Past death_span, exceeding MAX_TRACKED_WORKERS clears prior observations so no worker is
    // declared dead prematurely.
    let stalled_at_clear =
        tracker.observe_live_workers(&every_worker, t0 + Duration::from_secs(45), None);
    assert!(stalled_at_clear.is_empty());
    assert_eq!(tracker.tracked_count(), half_plus_one);

    // A smaller subsequent snapshot containing worker 1 keeps the reset timestamp from t0 + 45s.
    assert!(tracker
        .observe_live_workers(&[with_30_s(1)], t0 + Duration::from_secs(60), None)
        .is_empty());
    assert_eq!(
        pairs(tracker.observe_live_workers(&[with_30_s(1)], t0 + Duration::from_secs(75), None)),
        vec![(1, 10)]
    );
}

fn dead(worker_id: i32, settle_span: Duration) -> UnreapedWorker {
    UnreapedWorker {
        worker_id,
        settle_span,
    }
}

#[test]
fn begun_work_waits_for_the_settle_span_of_its_worker_from_the_first_read() {
    let mut clock = DeadWorkerClock::new();
    let first = Instant::now();
    let second = Duration::from_secs(1);
    let slow = dead(1, second * 35);
    let quick = dead(2, second * 6);
    assert_eq!(
        clock.begun_work_at(slow, first),
        BegunWork::WaitsForTheSettleSpan
    );
    assert_eq!(
        clock.begun_work_at(quick, first + second),
        BegunWork::WaitsForTheSettleSpan
    );
    assert_eq!(
        clock.begun_work_at(quick, first + second * 6),
        BegunWork::WaitsForTheSettleSpan,
        "each worker has its own first read"
    );
    assert_eq!(
        clock.begun_work_at(quick, first + second * 7),
        BegunWork::Settled
    );
    assert_eq!(
        clock.begun_work_at(slow, first + second * 34),
        BegunWork::WaitsForTheSettleSpan
    );
    assert_eq!(
        clock.begun_work_at(slow, first + second * 35),
        BegunWork::Settled
    );
}

#[test]
fn the_clock_forgets_a_worker_that_a_whole_pass_did_not_find() {
    let mut clock = DeadWorkerClock::new();
    let first = Instant::now();
    let _waits = clock.begun_work_at(dead(1, Duration::from_secs(5)), first);
    let _waits = clock.begun_work_at(dead(2, Duration::from_secs(5)), first);
    clock.keep_only(&HashSet::from([2]));
    let known: Vec<i32> = clock.known.keys().copied().collect();
    assert_eq!(known, [2]);
}

/// The clock names the earliest open settle span, and no span that ended: a pass
/// that failed at the end of a span does not make the reaper pass again at once.
#[test]
fn the_clock_names_the_earliest_open_settle_span() {
    let mut clock = DeadWorkerClock::new();
    let first = Instant::now();
    let second = Duration::from_secs(1);
    assert_eq!(clock.next_settlement_after(first), NextSettlement::NoneOpen);
    let _waits = clock.begun_work_at(dead(1, second * 35), first);
    let _waits = clock.begun_work_at(dead(2, second * 6), first);
    let _waits = clock.begun_work_at(dead(3, Duration::MAX), first);
    assert_eq!(
        clock.next_settlement_after(first),
        NextSettlement::At(first + second * 6)
    );
    assert_eq!(
        clock.next_settlement_after(first + second * 6),
        NextSettlement::At(first + second * 35)
    );
    assert_eq!(
        clock.next_settlement_after(first + second * 35),
        NextSettlement::NoneOpen,
        "a span past the range of the clock never ends"
    );
}

/// The clock starts after the declaration also when the pass that declares the
/// death takes long: the time that the pass ran before its read counts.
#[test]
fn the_settle_span_counts_from_the_read_and_not_from_the_start_of_the_pass() {
    let mut clock = DeadWorkerClock::new();
    let pass_start = Instant::now();
    let worker = dead(1, Duration::from_secs(6));
    let read_after = Duration::from_secs(4);
    let mut settle = SettleRule::AfterTheSettleSpan {
        clock: &mut clock,
        now: pass_start,
    };
    let _waits = settle.begun_work_of(worker, read_after);
    let mut next_pass = SettleRule::AfterTheSettleSpan {
        clock: &mut clock,
        now: pass_start + Duration::from_secs(6),
    };
    assert_eq!(
        next_pass.begun_work_of(worker, Duration::ZERO),
        BegunWork::WaitsForTheSettleSpan
    );
}

/// The declaration tells the dead worker at once, on its own channel.
#[tokio::test]
async fn a_declaration_owes_the_notice_to_the_dead_worker() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let pool = core_pool_for(db.url());
    let ids = register_worker(&mut client, &minimal_worker_request("told-worker"))
        .await
        .expect("register the worker");
    let stalled = StalledWorker {
        registration: WorkerRegistration {
            worker_id: ids.worker_id,
            booted_at: booted_at_of(&client, ids.worker_id).await,
        },
        beat_count: 0,
    };
    let declared = declare_dead(&pool, StatementLog::Off, stalled)
        .await
        .expect("the declaration");
    assert!(declared.is_some());
    let owed: Vec<(String, String)> = client
        .query(
            "SELECT channel, payload FROM perennial.perennial_notice_outbox",
            &[],
        )
        .await
        .expect("read the owed notices")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let channel = format!("perennial_worker_{}", ids.worker_id);
    assert_eq!(owed, [(channel, "declared_dead".to_owned())]);
    let again = declare_dead(&pool, StatementLog::Off, stalled)
        .await
        .expect("a second declaration");
    assert_eq!(again, None, "a dead worker is not declared again");
}
