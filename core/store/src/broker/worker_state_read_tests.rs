//! The worker facts read against PostgreSQL: the latest snapshot of each
//! worker, its profile, a worker that never reported, the typed seats,
//! telemetry state, names and child processes, and the state of the worker
//! row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::StatementLog;
use crate::broker::ops::worker_facts::{
    read_worker_facts, WorkerFacts, WorkerFactsRead, WorkerStateOfRow, ENDED_WORKER_LISTED_SECONDS,
};
use crate::broker::worker_state::{
    ChildDrainClock, ChildState, HandlerChildSnapshotState, TelemetryState,
};
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::task::ExecutionMode;

/// When the drain clock of the draining child of [`insert_snapshot`]
/// started, in seconds of the Unix epoch.
const DRAIN_STARTED_AT_SECONDS: i64 = 1_800_000_100;

/// The deadline of that drain clock, in seconds of the Unix epoch.
const DRAIN_DEADLINE_SECONDS: i64 = 1_800_000_400;

/// The time `seconds` after the Unix epoch.
fn epoch_seconds(seconds: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(seconds, 0).expect("a time")
}

/// The columns of one snapshot that a test sets.
pub(crate) struct Snapshot<'a> {
    pub(crate) worker_id: i32,
    pub(crate) age_secs: i64,
    pub(crate) attempts_running: i32,
    pub(crate) profile: Option<&'a str>,
}

impl<'a> Snapshot<'a> {
    pub(crate) fn of(worker_id: i32) -> Self {
        Self {
            worker_id,
            age_secs: 0,
            attempts_running: 0,
            profile: None,
        }
    }
}

/// Inserts a snapshot of `queue_ids` with two child processes (a serving
/// shared async child and a draining shared thread child) and the first task
/// of the registry as the task without a body.
pub(crate) async fn insert_snapshot(
    client: &tokio_postgres::Client,
    snapshot: &Snapshot<'_>,
    queues: &[i16],
) {
    client
        .execute(
            "INSERT INTO perennial.perennial_worker_states ( \
                 worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
                 pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
                 seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                 child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, \
                 child_pids, child_modes, child_states, child_occupants, child_stuck, \
                 child_drain_started_at, child_drain_deadline, \
                 tasks_without_body, hostname, profile_name, app_databases_without_listen, \
                 app_databases_without_listen_since \
             ) VALUES ( \
                 $1, perennial.perennial_now() - ($2::bigint * interval '1 second'), \
                 perennial.perennial_now(), 1000, 2000, \
                 4242, 500, $3, 1, 0, \
                 1, 2, 3, 1, \
                 2, 1, 3, 1, $4, \
                 ARRAY[7001, 7002]::integer[], ARRAY[2, 3]::smallint[], ARRAY[1, 2]::smallint[], \
                 ARRAY[2, 1]::smallint[], ARRAY[0, 1]::smallint[], \
                 $6, $7, \
                 ARRAY[(SELECT min(task_name_id) FROM perennial.perennial_task_names)]::integer[], \
                 'snapshot-host', $5, '{}', '{}' \
             )",
            &[
                &snapshot.worker_id,
                &snapshot.age_secs,
                &snapshot.attempts_running,
                &queues,
                &snapshot.profile,
                &vec![epoch_seconds(DRAIN_STARTED_AT_SECONDS)],
                &vec![epoch_seconds(DRAIN_DEADLINE_SECONDS)],
            ],
        )
        .await
        .expect("insert a worker snapshot");
}

pub(crate) async fn insert_worker(client: &tokio_postgres::Client, dead: bool, drain: bool) -> i32 {
    let row = client
        .query_one(
            "INSERT INTO perennial.perennial_workers ( \
                 worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, \
                 drain_requested_at, drain_command_id, pid, hostname, process_name, capabilities, \
                 schema_version, death_span, settle_span, claim_lease \
             ) VALUES ( \
                 nextval('perennial.perennial_worker_id'), 0, perennial.perennial_now(), \
                 perennial.perennial_now(), \
                 CASE WHEN $1 THEN perennial.perennial_now() END, NULL, \
                 CASE WHEN $2 THEN perennial.perennial_now() END, \
                 CASE WHEN $2 THEN '00000000-0000-7000-8000-000000000001'::uuid END, \
                 9100, 'extra-host', 'extra-worker', E'\\\\x01'::bytea, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds' \
             ) RETURNING worker_id",
            &[&dead, &drain],
        )
        .await
        .expect("insert a worker");
    row.get(0)
}

async fn facts_of(fixture: &TaskSendFixture) -> WorkerFactsRead {
    read_worker_facts(&fixture.core, StatementLog::Off)
        .await
        .expect("read the worker facts")
}

fn fact_of(read: &WorkerFactsRead, worker_id: i32) -> &WorkerFacts {
    read.reported()
        .find(|worker| worker.worker_id == worker_id)
        .unwrap_or_else(|| panic!("worker {worker_id} reported"))
}

/// Two snapshots of one worker and one of another: the list holds each
/// worker once, with its newest snapshot, by worker id.
#[tokio::test]
async fn the_list_holds_the_latest_snapshot_of_each_worker() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    let first = fixture.ids.worker_id;
    let second = insert_worker(&client, false, false).await;
    insert_snapshot(
        &client,
        &Snapshot {
            attempts_running: 1,
            age_secs: 60,
            ..Snapshot::of(first)
        },
        &[queue],
    )
    .await;
    insert_snapshot(
        &client,
        &Snapshot {
            attempts_running: 5,
            ..Snapshot::of(first)
        },
        &[queue],
    )
    .await;
    insert_snapshot(&client, &Snapshot::of(second), &[queue]).await;

    let read = facts_of(&fixture).await;
    let ids: Vec<i32> = read.reported().map(|worker| worker.worker_id).collect();
    assert_eq!(ids, [first.min(second), first.max(second)]);
    assert_eq!(fact_of(&read, first).snapshot.attempts_running, 5);
    assert_eq!(read.not_yet_reported().count(), 0);
}

/// The profile of a snapshot reads back; a snapshot with no profile reads as
/// none.
#[tokio::test]
async fn each_worker_read_returns_the_profile_of_its_snapshot() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    let first = fixture.ids.worker_id;
    let second = insert_worker(&client, false, false).await;
    insert_snapshot(
        &client,
        &Snapshot {
            profile: Some("batch.fast-1"),
            ..Snapshot::of(first)
        },
        &[queue],
    )
    .await;
    insert_snapshot(&client, &Snapshot::of(second), &[queue]).await;

    let read = facts_of(&fixture).await;
    assert_eq!(
        fact_of(&read, first).snapshot.profile.as_deref(),
        Some("batch.fast-1")
    );
    assert_eq!(fact_of(&read, second).snapshot.profile, None);
}

/// A worker with no snapshot is listed apart, with its row facts, and is
/// not filled with zeros.
#[tokio::test]
async fn a_worker_that_never_reported_is_listed_apart() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;

    let read = facts_of(&fixture).await;
    assert_eq!(read.reported().count(), 0);
    assert_eq!(read.not_yet_reported().count(), 1);
    let silent = read.not_yet_reported().next().expect("one silent worker");
    assert_eq!(silent.worker_id, fixture.ids.worker_id);
    assert_eq!(silent.state, WorkerStateOfRow::Live);
    drop(client);
}

/// A reported worker reads its seats, telemetry state, queue and task names
/// and typed child processes.
#[tokio::test]
async fn a_worker_that_reported_reads_its_typed_facts() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    insert_snapshot(&client, &Snapshot::of(fixture.ids.worker_id), &[queue]).await;

    let read = facts_of(&fixture).await;
    let worker = fact_of(&read, fixture.ids.worker_id);
    let snapshot = &worker.snapshot;
    assert_eq!(
        (
            snapshot.seats.isolated,
            snapshot.seats.shared_async,
            snapshot.seats.shared_thread,
            snapshot.seats.down
        ),
        (1, 2, 3, 1)
    );
    assert_eq!(snapshot.seats.total(), 6);
    assert_eq!(snapshot.telemetry, TelemetryState::Serving);
    assert_eq!(snapshot.handler_child, HandlerChildSnapshotState::Off);
    assert_eq!(snapshot.queues, ["default"]);
    assert_eq!(snapshot.tasks_without_body_count, 1);
    assert_eq!(snapshot.tasks_without_body.len(), 1);
    assert!(snapshot.app_databases_without_listen.is_empty());
    assert_eq!(snapshot.child_process_count, 2);
    assert_eq!(snapshot.child_processes.len(), 2);
    let serving = &snapshot.child_processes[0];
    assert_eq!(
        (
            serving.pid,
            serving.mode,
            serving.state,
            serving.occupants,
            serving.stuck_occupants
        ),
        (7001, ExecutionMode::SharedAsync, ChildState::Serving, 2, 0)
    );
    assert_eq!(serving.drain, ChildDrainClock::NoDrainClock);
    let draining = &snapshot.child_processes[1];
    assert_eq!(
        (draining.mode, draining.state, draining.stuck_occupants),
        (ExecutionMode::SharedThread, ChildState::Draining, 1)
    );
    assert_eq!(
        draining.drain,
        ChildDrainClock::Running {
            started_at: epoch_seconds(DRAIN_STARTED_AT_SECONDS),
            deadline: epoch_seconds(DRAIN_DEADLINE_SECONDS),
        },
        "the draining child reads back with its drain clock"
    );
    assert_eq!(snapshot.hostname, "snapshot-host");
    assert_eq!(snapshot.pid, 4242);
}

/// Each stage of the handler child reads back as its closed type; a code
/// outside the stages is a stored fact that the read names.
#[tokio::test]
async fn the_worker_facts_read_each_stage_of_the_handler_child() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    let worker_id = fixture.ids.worker_id;
    insert_snapshot(&client, &Snapshot::of(worker_id), &[queue]).await;
    let stages = [
        (1_i16, HandlerChildSnapshotState::Off),
        (2, HandlerChildSnapshotState::Starting),
        (3, HandlerChildSnapshotState::Up),
        (4, HandlerChildSnapshotState::Down),
    ];
    for (code, stage) in stages {
        client
            .execute(
                "UPDATE perennial.perennial_worker_states SET handler_child_state = $2 \
                 WHERE worker_id = $1",
                &[&worker_id, &code],
            )
            .await
            .expect("set the stage of the handler child");
        let read = facts_of(&fixture).await;
        assert_eq!(fact_of(&read, worker_id).snapshot.handler_child, stage);
    }
}

/// A live worker, a worker with a drain request and a declared-dead worker
/// read as three states, each with its time.
#[tokio::test]
async fn the_state_of_a_worker_row_is_live_draining_or_declared_dead() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    let draining = insert_worker(&client, false, true).await;
    let dead = insert_worker(&client, true, false).await;
    for worker_id in [fixture.ids.worker_id, draining, dead] {
        insert_snapshot(&client, &Snapshot::of(worker_id), &[queue]).await;
    }

    let read = facts_of(&fixture).await;
    assert_eq!(
        fact_of(&read, fixture.ids.worker_id).state,
        WorkerStateOfRow::Live
    );
    assert!(matches!(
        fact_of(&read, draining).state,
        WorkerStateOfRow::DrainRequested { .. }
    ));
    assert!(matches!(
        fact_of(&read, dead).state,
        WorkerStateOfRow::DeclaredDead { .. }
    ));
}

/// A worker that stopped cleanly reads stopped with its stop time, and a
/// stop older than the listing window is not listed.
#[tokio::test]
async fn a_stopped_worker_reads_stopped_until_the_listing_window_passes() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    let stopped = insert_worker(&client, false, false).await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&stopped],
        )
        .await
        .expect("stop the worker");
    insert_snapshot(&client, &Snapshot::of(stopped), &[queue]).await;
    let read = facts_of(&fixture).await;
    assert!(matches!(
        fact_of(&read, stopped).state,
        WorkerStateOfRow::Stopped { .. }
    ));
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET alive_at = perennial.perennial_now() - interval '1 hour', \
                 stopped_at = perennial.perennial_now() - make_interval(secs => $2::double precision) \
             WHERE worker_id = $1",
            &[&stopped, &(ENDED_WORKER_LISTED_SECONDS + 5.0)],
        )
        .await
        .expect("age the stop");
    let aged = facts_of(&fixture).await;
    assert!(
        aged.reported().all(|worker| worker.worker_id != stopped),
        "a stop past the window is not listed"
    );
}

/// A worker that the reaper finished stays listed as declared dead until the
/// listing window passes; past it, the row is not listed.
#[tokio::test]
async fn a_reaped_worker_reads_declared_dead_until_the_listing_window_passes() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let queue = fixture.ids.queues["default"];
    let reaped = insert_worker(&client, true, false).await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET reaped_at = dead_at WHERE worker_id = $1",
            &[&reaped],
        )
        .await
        .expect("reap the worker");
    insert_snapshot(&client, &Snapshot::of(reaped), &[queue]).await;
    insert_snapshot(&client, &Snapshot::of(fixture.ids.worker_id), &[queue]).await;

    let read = facts_of(&fixture).await;
    assert!(matches!(
        fact_of(&read, reaped).state,
        WorkerStateOfRow::DeclaredDead { .. }
    ));
    client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET alive_at = perennial.perennial_now() - interval '1 hour', \
                 dead_at = perennial.perennial_now() - make_interval(secs => $2::double precision), \
                 reaped_at = perennial.perennial_now() - make_interval(secs => $2::double precision) \
             WHERE worker_id = $1",
            &[&reaped, &(ENDED_WORKER_LISTED_SECONDS + 5.0)],
        )
        .await
        .expect("age the death");
    let aged = facts_of(&fixture).await;
    assert!(
        aged.reported().all(|worker| worker.worker_id != reaped),
        "a declared death past the window is not listed"
    );
}
