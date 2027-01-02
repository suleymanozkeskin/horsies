//! Which live worker writes the registry again when its last writer is gone,
//! and what it writes, on PostgreSQL.
//!
//! The tests use two builds of one app. The new build caps the queue
//! `payments`, moves the task `pay` to the queue `cards`, raises the bound of a
//! signal, adds the schedule `nightly` and drops the schedule `weekly`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use super::{
    do_registry_duty, read_registry_duty, LastWriter, RefreshDone, RefreshFailure, RegistryDuty,
    RegistryOwner, ScheduleSetWrite, WrittenRows, REGISTRY_HANDOVER_TIME,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{
    register_worker, RegistrationError, RegistrationRequest, WorkerRegistration,
    REGISTRY_ORDER_LOCK_KEY1, REGISTRY_ORDER_LOCK_KEY2,
};
use crate::broker::schedules::{pause_schedule, PauseScheduleRequest};
use crate::history::identity::uuid7::mint_task_id;
use crate::test_support::registries::{
    empty_request, queued_task, registration_on, simple_workflow, uncapped_queue,
};
use crate::test_support::TestDatabase;
use perennial_core_model::core::declarations::{
    CodeScheduleDeclaration, CodeSchedules, QueueDeclaration, RetentionKind, RunLimitBinding,
    RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleSetDeclaration,
    ScheduleTargetSpec, SignalDeclaration, WorkflowForm,
};
use perennial_core_model::core::task::execution::ExecutionMode;

const PAYMENTS: &str = "payments";
const CARDS: &str = "cards";
const TASK: &str = "pay";

fn schedule(name: &str) -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        name: name.to_owned(),
        target: ScheduleTargetSpec::Task {
            task_name: TASK.to_owned(),
            priority: None,
            deadline_after: None,
            retention: RetentionKind::Period { days: 14 },
        },
        pattern: perennial_core_model::core::SchedulePattern::Hourly(
            perennial_core_model::core::HourlySchedule {
                minute: 0,
                second: 0,
            },
        ),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input: b"{}".to_vec(),
    }
}

/// The declaration of a worker of one build.
fn build(
    cap_of_payments: Option<i32>,
    queue_of_the_task: &str,
    signal_bound: i32,
    code_schedule: &str,
) -> RegistrationRequest {
    let mut request = empty_request("a-worker-of-the-app");
    request.queues.push(QueueDeclaration {
        permit_limit: cap_of_payments,
        ..uncapped_queue(PAYMENTS, 50)
    });
    request.queues.push(uncapped_queue(CARDS, 50));
    let task = queued_task(TASK, queue_of_the_task, ExecutionMode::Isolated);
    request.tasks.push(task);
    let mut workflow = simple_workflow("invoice", WorkflowForm::DurableFunction);
    workflow.signals.push(SignalDeclaration {
        name: "paid".to_owned(),
        buffer_limit: signal_bound,
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
    });
    request.workflows.push(workflow);
    request
        .code_schedules
        .listed_mut()
        .push(schedule(code_schedule));
    request
}

fn old_build() -> RegistrationRequest {
    build(None, PAYMENTS, 3, "weekly")
}

fn new_build() -> RegistrationRequest {
    build(Some(5), CARDS, 9, "nightly")
}

/// What the registry holds of the two builds.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Registry {
    last_writer: i32,
    registrant_of_the_task: i32,
    queue_of_the_task: String,
    cap_of_payments: Option<i32>,
    signal_bound: i32,
    /// The code schedules that have a definition and a state row.
    code_schedules: Vec<String>,
}

async fn registry(client: &Client) -> Registry {
    let row = client
        .query_one(
            "SELECT \
                 (SELECT registered_by FROM perennial.perennial_cluster_settings), \
                 t.registered_by, \
                 q.name, \
                 ( \
                     SELECT p.permit_limit FROM perennial.perennial_queue_permit_pools p \
                     JOIN perennial.perennial_queues c ON c.queue_id = p.queue_id \
                     WHERE c.name = $2 \
                 ), \
                 (SELECT buffer_limit FROM perennial.perennial_signal_names WHERE name = 'paid'), \
                 ARRAY( \
                     SELECT n.name FROM perennial.perennial_schedule_definitions d \
                     JOIN perennial.perennial_schedule_state s USING (schedule_name_id) \
                     JOIN perennial.perennial_schedule_names n USING (schedule_name_id) \
                     WHERE d.owner = 1 ORDER BY n.name \
                 ) \
             FROM perennial.perennial_task_names t \
             JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
             WHERE t.name = $1",
            &[&TASK, &PAYMENTS],
        )
        .await
        .expect("read the registry");
    Registry {
        last_writer: row.get(0),
        registrant_of_the_task: row.get(1),
        queue_of_the_task: row.get(2),
        cap_of_payments: row.get(3),
        signal_bound: row.get(4),
        code_schedules: row.get(5),
    }
}

/// The registry that the worker `worker_id` of the old build writes.
fn registry_of_the_old_build(worker_id: i32) -> Registry {
    Registry {
        last_writer: worker_id,
        registrant_of_the_task: worker_id,
        queue_of_the_task: PAYMENTS.to_owned(),
        cap_of_payments: None,
        signal_bound: 3,
        code_schedules: vec!["weekly".to_owned()],
    }
}

/// The registry that the worker `worker_id` of the new build writes.
fn registry_of_the_new_build(worker_id: i32) -> Registry {
    Registry {
        last_writer: worker_id,
        registrant_of_the_task: worker_id,
        queue_of_the_task: CARDS.to_owned(),
        cap_of_payments: Some(5),
        signal_bound: 9,
        code_schedules: vec!["nightly".to_owned()],
    }
}

async fn register(client: &mut Client, request: &RegistrationRequest) -> i32 {
    register_worker(client, request)
        .await
        .expect("register a worker")
        .worker_id
}

/// The worker `worker_id` stopped `ago`.
async fn stopped(client: &Client, worker_id: i32, ago: Duration) {
    let seconds = i64::try_from(ago.as_secs()).expect("a short time");
    let changed = client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET alive_at = perennial.perennial_now() - interval '1 hour', \
                 stopped_at = perennial.perennial_now() - $2::bigint * interval '1 second' \
             WHERE worker_id = $1",
            &[&worker_id, &seconds],
        )
        .await
        .expect("stop the worker");
    assert_eq!(changed, 1);
}

/// The bound of each transaction of a refresh, when the test does not cut one.
const AMPLE: Duration = Duration::from_secs(30);

/// What a refresh wrote when nothing was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Refreshed {
    LeftToTheNewestWorker,
    Wrote {
        rows: WrittenRows,
        /// The name of the written set.
        schedule_set: Option<String>,
    },
}

fn wrote(rows: WrittenRows, schedule_set: Option<&str>) -> Refreshed {
    Refreshed::Wrote {
        rows,
        schedule_set: schedule_set.map(str::to_owned),
    }
}

fn wrote_nothing() -> Refreshed {
    wrote(WrittenRows::NoRow, None)
}

/// A whole declaration of one of the two builds, with the schedules of its set.
fn wrote_the_whole_build() -> Refreshed {
    wrote(WrittenRows::WholeDeclaration, Some("test-set"))
}

fn tasks(names: &[&str]) -> WrittenRows {
    WrittenRows::Tasks(names.iter().map(|name| (*name).to_owned()).collect())
}

async fn refresh(client: &mut Client, worker_id: i32, request: &RegistrationRequest) -> Refreshed {
    let registration = registration_on(client, worker_id).await;
    let done = do_registry_duty(client, AMPLE, registration, request, None)
        .await
        .expect("a refresh of a live worker");
    match done {
        RefreshDone::LeftToTheNewestWorker => Refreshed::LeftToTheNewestWorker,
        RefreshDone::Done { rows, schedule_set } => Refreshed::Wrote {
            rows,
            schedule_set: match schedule_set {
                ScheduleSetWrite::NotOwed => None,
                ScheduleSetWrite::Written(name) => Some(name),
                ScheduleSetWrite::NotWritten {
                    schedule_set,
                    cause,
                } => panic!("the set {schedule_set} is not written: {cause}"),
            },
        },
    }
}

#[tokio::test]
async fn a_late_start_of_an_old_build_counts_only_while_its_worker_lives() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let new = register(&mut client, &new_build()).await;
    let old = register(&mut client, &old_build()).await;

    let while_old_lives = refresh(&mut client, new, &new_build()).await;
    assert_eq!(while_old_lives, wrote_nothing());
    assert_eq!(
        registry(&client).await,
        registry_of_the_old_build(old),
        "the newest registration of a live worker counts"
    );

    stopped(&client, old, Duration::ZERO).await;
    let after_old_stopped = refresh(&mut client, new, &new_build()).await;

    assert_eq!(after_old_stopped, wrote_the_whole_build());
    assert_eq!(registry(&client).await, registry_of_the_new_build(new));
    db.drop().await;
}

#[tokio::test]
async fn a_worker_of_the_old_build_leaves_the_registry_to_a_live_worker_of_the_new_build() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let old = register(&mut client, &old_build()).await;
    let first_new = register(&mut client, &new_build()).await;
    let last_new = register(&mut client, &new_build()).await;
    stopped(&client, last_new, Duration::ZERO).await;

    let of_the_old = refresh(&mut client, old, &old_build()).await;
    assert_eq!(of_the_old, Refreshed::LeftToTheNewestWorker);
    assert_eq!(registry(&client).await, registry_of_the_new_build(last_new));

    let of_the_new = refresh(&mut client, first_new, &new_build()).await;
    assert_eq!(of_the_new, wrote_the_whole_build());
    assert_eq!(
        registry(&client).await,
        registry_of_the_new_build(first_new)
    );

    let again = refresh(&mut client, old, &old_build()).await;
    assert_eq!(again, wrote_nothing());
    db.drop().await;
}

#[tokio::test]
async fn a_scale_in_of_the_last_registrant_is_one_write_and_then_no_worker_writes() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let first = register(&mut client, &new_build()).await;
    let second = register(&mut client, &new_build()).await;
    let last = register(&mut client, &new_build()).await;
    stopped(&client, last, Duration::ZERO).await;

    let written = refresh(&mut client, second, &new_build()).await;

    assert_eq!(written, wrote_the_whole_build());
    assert_eq!(
        registry(&client).await,
        registry_of_the_new_build(second),
        "a live worker is the registrant of equal values too"
    );
    for worker in [first, second] {
        let later = refresh(&mut client, worker, &new_build()).await;
        assert_eq!(later, wrote_nothing(), "worker {worker}");
    }
    db.drop().await;
}

#[tokio::test]
async fn an_older_worker_writes_after_the_handover_time_and_a_newer_one_takes_the_registry_back() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let old = register(&mut client, &old_build()).await;
    let new = register(&mut client, &new_build()).await;
    let last = register(&mut client, &new_build()).await;
    // `new` is live and does not refresh, as a worker that drains.
    let almost = REGISTRY_HANDOVER_TIME.saturating_sub(Duration::from_secs(5));
    stopped(&client, last, almost).await;
    let early = refresh(&mut client, old, &old_build()).await;
    assert_eq!(early, Refreshed::LeftToTheNewestWorker);

    stopped(&client, last, REGISTRY_HANDOVER_TIME).await;
    let late = refresh(&mut client, old, &old_build()).await;
    assert_eq!(late, wrote_the_whole_build());
    assert_eq!(registry(&client).await, registry_of_the_old_build(old));

    let taken_back = refresh(&mut client, new, &new_build()).await;
    assert_eq!(taken_back, wrote_the_whole_build());
    assert_eq!(registry(&client).await, registry_of_the_new_build(new));
    db.drop().await;
}

/// The state row of the schedule `nightly`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Nightly {
    /// The command that paused it; none while it fires.
    pause_command: Option<Uuid>,
    next_fire_at: DateTime<Utc>,
    has_definition: bool,
}

async fn nightly(client: &Client) -> Option<Nightly> {
    client
        .query_opt(
            "SELECT s.pause_command_id, s.next_fire_at, d.schedule_name_id IS NOT NULL \
             FROM perennial.perennial_schedule_names n \
             JOIN perennial.perennial_schedule_state s USING (schedule_name_id) \
             LEFT JOIN perennial.perennial_schedule_definitions d USING (schedule_name_id) \
             WHERE n.name = 'nightly'",
            &[],
        )
        .await
        .expect("read the state row of the schedule")
        .map(|row| Nightly {
            pause_command: row.get(0),
            next_fire_at: row.get(1),
            has_definition: row.get(2),
        })
}

/// Pauses `nightly` by the operator command, and moves its next fire time three
/// hours back: three fire times passed.
async fn pause_nightly_with_missed_fire_times(db: &TestDatabase, client: &Client) -> Nightly {
    let pool = session_core_pool_for_test_url(db.url(), 1);
    let request = PauseScheduleRequest {
        name: "nightly".to_owned(),
        command_id: mint_task_id().expect("a command id"),
        operator_reason: "a holiday".to_owned(),
    };
    let _paused = pause_schedule(&pool, StatementLog::Off, &request)
        .await
        .expect("pause the schedule");
    let _moved = client
        .execute(
            "UPDATE perennial.perennial_schedule_state \
             SET next_fire_at = next_fire_at - interval '3 hours'",
            &[],
        )
        .await
        .expect("move the next fire time back");
    let paused = nightly(client).await.expect("the schedule has a state row");
    assert_eq!(paused.pause_command, Some(request.command_id));
    paused
}

#[tokio::test]
async fn a_schedule_that_a_late_old_build_removed_comes_back_with_its_pause_and_its_missed_fires() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let new = register(&mut client, &new_build()).await;
    let paused = pause_nightly_with_missed_fire_times(&db, &client).await;
    let old = register(&mut client, &old_build()).await;
    let removed = Nightly {
        has_definition: false,
        ..paused.clone()
    };
    assert_eq!(
        nightly(&client).await,
        Some(removed),
        "the pause is a fact of the operator, not of the definition"
    );
    stopped(&client, old, Duration::ZERO).await;

    let duty = refresh(&mut client, new, &new_build()).await;

    assert_eq!(duty, wrote_the_whole_build());
    assert_eq!(nightly(&client).await, Some(paused));
    db.drop().await;
}

#[tokio::test]
async fn a_schedule_that_a_later_start_lists_again_keeps_its_pause_and_fires_from_that_start_on() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let _new = register(&mut client, &new_build()).await;
    let paused = pause_nightly_with_missed_fire_times(&db, &client).await;
    let _old = register(&mut client, &old_build()).await;

    let _later = register(&mut client, &new_build()).await;

    let after = nightly(&client)
        .await
        .expect("the schedule has a state row");
    assert_eq!(after.pause_command, paused.pause_command);
    assert!(after.has_definition);
    assert!(
        after.next_fire_at > paused.next_fire_at + TimeDelta::hours(2),
        "the next fire time moved from {} to {}",
        paused.next_fire_at,
        after.next_fire_at
    );
    db.drop().await;
}

/// Another service on the same database: it declares no task of the two builds.
fn other_service() -> RegistrationRequest {
    let mut request = empty_request("other-service");
    request.queues.push(uncapped_queue("mail", 50));
    request
        .tasks
        .push(queued_task("send_mail", "mail", ExecutionMode::Isolated));
    request
}

#[tokio::test]
async fn a_task_that_the_last_writer_does_not_declare_goes_to_the_newest_live_worker_that_does() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let older = register(&mut client, &old_build()).await;
    let new = register(&mut client, &new_build()).await;
    let late_old = register(&mut client, &old_build()).await;
    let other = register(&mut client, &other_service()).await;
    stopped(&client, late_old, Duration::ZERO).await;
    let its_task_and_its_set = wrote(tasks(&[TASK]), Some("test-set"));

    let by_the_older = refresh(&mut client, older, &old_build()).await;
    assert_eq!(by_the_older, its_task_and_its_set);
    let by_the_new = refresh(&mut client, new, &new_build()).await;
    assert_eq!(by_the_new, its_task_and_its_set);

    let held = registry(&client).await;
    assert_eq!(
        (held.registrant_of_the_task, held.queue_of_the_task.as_str()),
        (new, CARDS)
    );
    assert_eq!(held.code_schedules, vec!["nightly".to_owned()]);
    assert_eq!(held.last_writer, other, "the other service keeps the rest");
    for (worker, request) in [(older, old_build()), (new, new_build())] {
        let later = refresh(&mut client, worker, &request).await;
        assert_eq!(later, wrote_nothing(), "worker {worker}");
    }
    db.drop().await;
}

/// The digest that the registry stores, and the digest of its rows.
async fn digests(client: &Client) -> (Uuid, Uuid) {
    let row = client
        .query_one(
            "SELECT registry_digest, perennial.perennial_registry_digest() \
             FROM perennial.perennial_cluster_settings",
            &[],
        )
        .await
        .expect("read the digests");
    (row.get(0), row.get(1))
}

/// A refresh that writes only the row of a task gives the task another queue. It is no whole
/// declaration, so it writes no settings, and it stores the digest of the rows all the same.
#[tokio::test]
async fn a_refresh_that_writes_the_rows_of_tasks_stores_the_digest_of_the_registry() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let new = register(&mut client, &new_build()).await;
    let late_old = register(&mut client, &old_build()).await;
    let _other = register(&mut client, &other_service()).await;
    stopped(&client, late_old, Duration::ZERO).await;
    let (before, of_the_rows) = digests(&client).await;
    assert_eq!(before, of_the_rows, "the last registration");

    let by_the_new = refresh(&mut client, new, &new_build()).await;

    assert_eq!(by_the_new, wrote(tasks(&[TASK]), Some("test-set")));
    assert_eq!(registry(&client).await.queue_of_the_task, CARDS);
    let (after, of_the_rows) = digests(&client).await;
    assert_eq!(after, of_the_rows, "the refresh");
    assert_ne!(after, before, "the task has another queue");
    db.drop().await;
}

#[tokio::test]
async fn two_workers_that_write_at_the_same_time_leave_the_registry_to_the_newer_one() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let older = register(&mut client, &old_build()).await;
    let newer = register(&mut client, &new_build()).await;
    let last = register(&mut client, &old_build()).await;
    stopped(&client, last, REGISTRY_HANDOVER_TIME).await;
    let mut holder = db.connect().await;
    let held = holder.transaction().await.expect("begin");
    let _locked = held
        .execute(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&REGISTRY_ORDER_LOCK_KEY1, &REGISTRY_ORDER_LOCK_KEY2],
        )
        .await
        .expect("hold the registry lock");
    let mut older_client = db.connect().await;
    let mut newer_client = db.connect().await;

    let (of_the_older, of_the_newer, ()) = tokio::join!(
        async { refresh(&mut older_client, older, &old_build()).await },
        async { refresh(&mut newer_client, newer, &new_build()).await },
        async {
            until_two_sessions_wait_for_the_registry(&client).await;
            held.commit().await.expect("give the registry lock back");
        }
    );

    assert_eq!(of_the_newer, wrote_the_whole_build());
    assert!(
        matches!(
            of_the_older,
            Refreshed::Wrote {
                rows: WrittenRows::WholeDeclaration | WrittenRows::NoRow,
                ..
            }
        ),
        "it wrote before the newer one, or found it live: {of_the_older:?}"
    );
    assert_eq!(registry(&client).await, registry_of_the_new_build(newer));
    db.drop().await;
}

/// A session of a server that makes `REPEATABLE READ` the default of every
/// transaction.
async fn repeatable_read_session(db: &TestDatabase) -> Client {
    let client = db.connect().await;
    client
        .batch_execute("SET default_transaction_isolation = 'repeatable read'")
        .await
        .expect("set the default of the session");
    client
}

/// The registration that waited for the other one reads what that one wrote, so
/// both take their own ids, also when the default of the server keeps one
/// snapshot for a transaction. The digest that the later one stores is the digest of what both
/// wrote.
#[tokio::test]
async fn two_registrations_at_once_pass_with_repeatable_read_as_the_default_of_the_server() {
    let db = crate::test_support::installed_database().await;
    let observer = db.connect().await;
    let mut holder = db.connect().await;
    let held = holder.transaction().await.expect("begin");
    let _locked = held
        .execute(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&REGISTRY_ORDER_LOCK_KEY1, &REGISTRY_ORDER_LOCK_KEY2],
        )
        .await
        .expect("hold the registry lock");
    let mut old_client = repeatable_read_session(&db).await;
    let mut new_client = repeatable_read_session(&db).await;
    let (old_request, new_request) = (old_build(), new_build());

    let (old, new, ()) = tokio::join!(
        register_worker(&mut old_client, &old_request),
        register_worker(&mut new_client, &new_request),
        async {
            until_two_sessions_wait_for_the_registry(&observer).await;
            held.commit().await.expect("give the registry lock back");
        }
    );

    assert!(old.is_ok(), "{old:?}");
    assert!(new.is_ok(), "{new:?}");
    let (stored, of_the_rows) = digests(&observer).await;
    assert_eq!(stored, of_the_rows);
    db.drop().await;
}

/// The longest wait for the two sessions of a race.
const RACE_WAIT: Duration = Duration::from_secs(20);

async fn until_two_sessions_wait_for_the_registry(observer: &Client) {
    let started = std::time::Instant::now();
    loop {
        let waiting: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_locks l \
                 JOIN pg_database d ON d.oid = l.database AND d.datname = current_database() \
                 WHERE l.locktype = 'advisory' AND l.classid = $1::integer::oid AND NOT l.granted",
                &[&REGISTRY_ORDER_LOCK_KEY1],
            )
            .await
            .expect("read the waiting sessions")
            .get(0);
        if waiting == 2 {
            return;
        }
        assert!(
            started.elapsed() < RACE_WAIT,
            "{waiting} of 2 sessions wait for the registry lock"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The new build with a run limit on its task.
fn new_build_with_a_limited_task() -> RegistrationRequest {
    let mut request = new_build();
    request.run_limits.push(RunLimitDeclaration {
        name: "per_customer".to_owned(),
        initial_max_open: 2,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    for task in &mut request.tasks {
        task.set_run_limit(Some(RunLimitBinding {
            limit_name: "per_customer".to_owned(),
            scope: RunLimitScope::WholeLimit,
        }));
    }
    request
}

#[tokio::test]
async fn a_refused_refresh_writes_nothing() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let live = register(&mut client, &new_build()).await;
    let gone = register(&mut client, &old_build()).await;
    stopped(&client, gone, Duration::ZERO).await;

    // The run limit of a task never changes: the stored task has none.
    let conflicting = new_build_with_a_limited_task();
    let registration = registration_on(&client, live).await;
    let refused = do_registry_duty(&mut client, AMPLE, registration, &conflicting, None).await;

    assert!(
        matches!(
            refused,
            Err(RefreshFailure::Registration(
                RegistrationError::TaskRunLimitConflict { .. }
            ))
        ),
        "got {refused:?}"
    );
    assert_eq!(
        registry(&client).await,
        registry_of_the_old_build(gone),
        "nothing of the refused declaration stays"
    );
    db.drop().await;
}

#[tokio::test]
async fn a_refresh_by_a_worker_that_is_not_live_is_refused_with_its_own_cause() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let gone = register(&mut client, &new_build()).await;
    stopped(&client, gone, Duration::ZERO).await;

    let stopped_one = registration_on(&client, gone).await;
    let not_live = do_registry_duty(&mut client, AMPLE, stopped_one, &old_build(), None).await;
    let unknown = gone + 1_000;
    let never = WorkerRegistration {
        worker_id: unknown,
        booted_at: stopped_one.booted_at,
    };
    let not_registered = do_registry_duty(&mut client, AMPLE, never, &old_build(), None).await;

    assert!(
        matches!(
            not_live,
            Err(RefreshFailure::Registration(RegistrationError::WorkerNotLive { worker_id }))
                if worker_id == gone
        ),
        "got {not_live:?}"
    );
    assert!(
        matches!(
            not_registered,
            Err(RefreshFailure::Registration(RegistrationError::WorkerNotRegistered {
                worker_id
            })) if worker_id == unknown
        ),
        "got {not_registered:?}"
    );
    assert_eq!(registry(&client).await, registry_of_the_new_build(gone));
    db.drop().await;
}

/// A set of code schedules that the registry holds.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredSet {
    name: String,
    registered_by: i32,
    schedules: Vec<String>,
}

fn stored_set(name: &str, registered_by: i32, schedules: &[&str]) -> StoredSet {
    StoredSet {
        name: name.to_owned(),
        registered_by,
        schedules: schedules.iter().map(|name| (*name).to_owned()).collect(),
    }
}

async fn stored_sets(client: &Client) -> Vec<StoredSet> {
    client
        .query(
            "SELECT c.name, c.registered_by, ARRAY( \
                 SELECT n.name FROM perennial.perennial_schedule_definitions d \
                 JOIN perennial.perennial_schedule_names n USING (schedule_name_id) \
                 WHERE d.schedule_set = c.name ORDER BY n.name \
             ) FROM perennial.perennial_schedule_sets c ORDER BY c.name",
            &[],
        )
        .await
        .expect("read the schedule sets")
        .iter()
        .map(|row| StoredSet {
            name: row.get(0),
            registered_by: row.get(1),
            schedules: row.get(2),
        })
        .collect()
}

/// The declaration of the service `name`, with a task of its own and the
/// schedules `schedules` in the set `name`.
fn service(name: &str, schedules: &[&str]) -> RegistrationRequest {
    let task = format!("{name}.task");
    let mut request = empty_request(name);
    request.queues.push(uncapped_queue(name, 50));
    request
        .tasks
        .push(queued_task(&task, name, ExecutionMode::Isolated));
    request.code_schedules = CodeSchedules::Set(ScheduleSetDeclaration {
        name: name.to_owned(),
        schedules: schedules
            .iter()
            .map(|name| CodeScheduleDeclaration {
                target: ScheduleTargetSpec::Task {
                    task_name: task.clone(),
                    priority: None,
                    deadline_after: None,
                    retention: RetentionKind::Period { days: 14 },
                },
                ..schedule(name)
            })
            .collect(),
    });
    request
}

/// Two services share the database. The worker of `reports` is the newest live
/// worker, so the whole registry is its own; it declares neither the task nor
/// the set of `billing`.
#[tokio::test]
async fn the_set_that_a_late_old_build_wrote_comes_back_beside_a_newer_worker_of_another_service() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let new_billing = service("billing", &["invoices", "dunning"]);
    let old_billing = service("billing", &["invoices", "letters"]);
    let reports = service("reports", &["weekly"]);
    let live = register(&mut client, &new_billing).await;
    let late = register(&mut client, &old_billing).await;
    let newest = register(&mut client, &reports).await;

    let while_late_lives = refresh(&mut client, live, &new_billing).await;
    assert_eq!(while_late_lives, wrote_nothing());
    let of_reports = stored_set("reports", newest, &["weekly"]);
    assert_eq!(
        stored_sets(&client).await,
        [
            stored_set("billing", late, &["invoices", "letters"]),
            of_reports.clone(),
        ]
    );

    stopped(&client, late, Duration::ZERO).await;
    let of_the_other_service = refresh(&mut client, newest, &reports).await;
    assert_eq!(of_the_other_service, wrote_nothing());
    let after = refresh(&mut client, live, &new_billing).await;

    assert_eq!(after, wrote(tasks(&["billing.task"]), Some("billing")));
    assert_eq!(
        stored_sets(&client).await,
        [
            stored_set("billing", live, &["dunning", "invoices"]),
            of_reports,
        ]
    );
    let again = refresh(&mut client, live, &new_billing).await;
    assert_eq!(again, wrote_nothing());
    db.drop().await;
}

/// An old build that lists the schedules and a new build whose set is empty:
/// the empty set is a fact that comes back too.
#[tokio::test]
async fn an_empty_set_comes_back_after_a_late_old_build_filled_it() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut empty = service("billing", &[]);
    // With no task of its own, the set is all that the worker has to write.
    empty.tasks.clear();
    let live = register(&mut client, &empty).await;
    assert_eq!(
        stored_sets(&client).await,
        [stored_set("billing", live, &[])]
    );
    let late = register(&mut client, &service("billing", &["invoices"])).await;
    let newest = register(&mut client, &other_service()).await;
    stopped(&client, late, Duration::ZERO).await;

    let read = {
        let pool = session_core_pool_for_test_url(db.url(), 1);
        let registration = registration_on(&client, live).await;
        read_registry_duty(&pool, StatementLog::Off, registration, &empty)
            .await
            .expect("read the duty of a live worker")
    };
    let of_no_set = refresh(&mut client, newest, &other_service()).await;
    let done = refresh(&mut client, live, &empty).await;

    assert_eq!(read, RegistryDuty::ScheduleSet("billing".to_owned()));
    assert_eq!(done, wrote(WrittenRows::NoRow, Some("billing")));
    assert_eq!(
        of_no_set,
        wrote_nothing(),
        "a worker that declares no set writes no schedule"
    );
    assert_eq!(
        stored_sets(&client).await,
        [stored_set("billing", live, &[])]
    );
    db.drop().await;
}

/// The old build of `billing` gave its schedule up, and the service `reports`
/// took the name. The live worker of `billing` still lists it.
struct TakenName {
    db: TestDatabase,
    client: Client,
    billing: RegistrationRequest,
    /// The live worker of `billing`.
    live: i32,
    /// The stopped worker of the old build of `billing`.
    late: i32,
    /// The worker of `reports`, the newest one.
    newest: i32,
}

async fn a_name_that_another_set_took() -> TakenName {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut billing = service("billing", &["invoices"]);
    billing.cluster_settings.batches_at_once = BATCHES_OF_BILLING;
    let live = register(&mut client, &billing).await;
    let late = register(&mut client, &service("billing", &[])).await;
    let newest = register(&mut client, &service("reports", &["invoices"])).await;
    stopped(&client, late, Duration::ZERO).await;
    TakenName {
        db,
        client,
        billing,
        live,
        late,
        newest,
    }
}

/// The batches at once that only the live build of `billing` declares.
const BATCHES_OF_BILLING: i32 = 17;

/// The registrant of the task `billing.task`, the worker that wrote the cluster
/// settings, and their batches at once.
async fn rows_beside_the_sets(client: &Client) -> (i32, i32, i32) {
    let row = client
        .query_one(
            "SELECT t.registered_by, s.registered_by, s.batches_at_once \
             FROM perennial.perennial_task_names t \
             CROSS JOIN perennial.perennial_cluster_settings s \
             WHERE t.name = 'billing.task'",
            &[],
        )
        .await
        .expect("read the rows beside the sets");
    (row.get(0), row.get(1), row.get(2))
}

/// The refresh wrote `rows`, and the name `invoices` of the set `reports`
/// refused the set `billing`.
fn assert_only_the_set_is_refused(done: &RefreshDone, rows: &WrittenRows) {
    let RefreshDone::Done {
        rows: written,
        schedule_set:
            ScheduleSetWrite::NotWritten {
                schedule_set,
                cause:
                    RefreshFailure::Registration(RegistrationError::ScheduleNameOwnedByOtherSet {
                        name,
                        declared_set,
                        owner_set,
                    }),
            },
    } = done
    else {
        panic!("the set alone is refused: {done:?}");
    };
    assert_eq!(written, rows);
    assert_eq!(
        [schedule_set, name, declared_set, owner_set],
        ["billing", "invoices", "billing", "reports"]
    );
}

#[tokio::test]
async fn the_task_rows_are_written_although_the_set_is_refused() {
    let mut case = a_name_that_another_set_took().await;

    for (pass, rows) in [
        ("the first pass", tasks(&["billing.task"])),
        ("a later pass", WrittenRows::NoRow),
    ] {
        let registration = registration_on(&case.client, case.live).await;
        let done = do_registry_duty(&mut case.client, AMPLE, registration, &case.billing, None)
            .await
            .unwrap_or_else(|failed| panic!("{pass}: {failed}"));
        assert_only_the_set_is_refused(&done, &rows);
        let (registrant, last_writer, _batches) = rows_beside_the_sets(&case.client).await;
        assert_eq!(
            (registrant, last_writer),
            (case.live, case.newest),
            "{pass}"
        );
        assert_eq!(
            stored_sets(&case.client).await,
            [
                stored_set("billing", case.late, &[]),
                stored_set("reports", case.newest, &["invoices"]),
            ],
            "{pass}"
        );
    }

    // `reports` gives the name up.
    let reports = register(&mut case.client, &service("reports", &["weekly"])).await;
    let after = refresh(&mut case.client, case.live, &case.billing).await;
    assert_eq!(after, wrote(WrittenRows::NoRow, Some("billing")));
    assert_eq!(
        stored_sets(&case.client).await,
        [
            stored_set("billing", case.live, &["invoices"]),
            stored_set("reports", reports, &["weekly"]),
        ]
    );
    case.db.drop().await;
}

#[tokio::test]
async fn the_whole_declaration_is_written_although_the_set_is_refused() {
    let mut case = a_name_that_another_set_took().await;
    stopped(&case.client, case.newest, Duration::ZERO).await;

    let registration = registration_on(&case.client, case.live).await;
    let done = do_registry_duty(&mut case.client, AMPLE, registration, &case.billing, None)
        .await
        .expect("the rows are written");

    assert_only_the_set_is_refused(&done, &WrittenRows::WholeDeclaration);
    assert_eq!(
        rows_beside_the_sets(&case.client).await,
        (case.live, case.live, BATCHES_OF_BILLING)
    );
    assert_eq!(
        stored_sets(&case.client).await,
        [
            stored_set("billing", case.late, &[]),
            stored_set("reports", case.newest, &["invoices"]),
        ]
    );

    let _reports = register(&mut case.client, &service("reports", &[])).await;
    let after = refresh(&mut case.client, case.live, &case.billing).await;
    assert_eq!(after, wrote(WrittenRows::NoRow, Some("billing")));
    assert_eq!(
        stored_sets(&case.client).await[0],
        stored_set("billing", case.live, &["invoices"])
    );
    case.db.drop().await;
}

/// A start keeps its one transaction: the refused set refuses the worker.
#[tokio::test]
async fn a_start_with_a_refused_set_writes_no_row() {
    let mut case = a_name_that_another_set_took().await;
    let before = rows_beside_the_sets(&case.client).await;

    let refused = register_worker(&mut case.client, &case.billing).await;

    assert!(
        matches!(
            refused,
            Err(RegistrationError::ScheduleNameOwnedByOtherSet { .. })
        ),
        "got {refused:?}"
    );
    assert_eq!(rows_beside_the_sets(&case.client).await, before);
    case.db.drop().await;
}

/// The first transaction of a refresh commits and the second one fails: the
/// state of a worker that dies between the two. Another live worker with the
/// set repairs it.
#[tokio::test]
async fn a_failed_write_of_the_set_leaves_the_rows_and_another_live_worker_writes_the_set() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let billing = service("billing", &["invoices"]);
    let other = register(&mut client, &billing).await;
    let first = register(&mut client, &billing).await;
    let late = register(&mut client, &service("billing", &[])).await;
    stopped(&client, late, Duration::ZERO).await;
    client
        .batch_execute(
            "ALTER TABLE perennial.perennial_schedule_sets \
             ADD CONSTRAINT no_write CHECK (false) NOT VALID",
        )
        .await
        .expect("make each write of a set fail");

    let registration = registration_on(&client, first).await;
    let done = do_registry_duty(&mut client, AMPLE, registration, &billing, None)
        .await
        .expect("the first transaction commits");

    assert!(
        matches!(
            &done,
            RefreshDone::Done {
                rows: WrittenRows::WholeDeclaration,
                schedule_set: ScheduleSetWrite::NotWritten {
                    schedule_set,
                    cause: RefreshFailure::Registration(RegistrationError::Statement(_)),
                },
            } if schedule_set == "billing"
        ),
        "{done:?}"
    );
    let (registrant, last_writer, _batches) = rows_beside_the_sets(&client).await;
    assert_eq!((registrant, last_writer), (first, first));
    let unrepaired = [stored_set("billing", late, &[])];
    assert_eq!(stored_sets(&client).await, unrepaired);

    client
        .batch_execute("ALTER TABLE perennial.perennial_schedule_sets DROP CONSTRAINT no_write")
        .await
        .expect("let the writes pass again");
    stopped(&client, first, Duration::ZERO).await;
    let repaired = refresh(&mut client, other, &billing).await;
    assert_eq!(
        repaired,
        wrote(WrittenRows::WholeDeclaration, Some("billing"))
    );
    assert_eq!(
        stored_sets(&client).await,
        [stored_set("billing", other, &["invoices"])]
    );
    db.drop().await;
}

/// The bound of a transaction that the test cuts: the first transaction of the
/// refresh, a few statements, ends inside it.
const CUT: Duration = Duration::from_secs(5);

/// A write of the set that waits for a lock past its bound does not take the
/// answer of the first transaction away.
#[tokio::test]
async fn a_write_of_the_set_that_passes_its_bound_leaves_the_rows() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let billing = service("billing", &["invoices"]);
    let live = register(&mut client, &billing).await;
    let late = register(&mut client, &billing).await;
    stopped(&client, late, Duration::ZERO).await;
    let mut holder = db.connect().await;
    let held = holder.transaction().await.expect("begin");
    let _locked = held
        .execute(
            "SELECT 1 FROM perennial.perennial_schedule_state FOR UPDATE",
            &[],
        )
        .await
        .expect("hold the state row of the schedule");

    let mut cut_client = db.connect().await;
    let registration = registration_on(&cut_client, live).await;
    let done = do_registry_duty(&mut cut_client, CUT, registration, &billing, None)
        .await
        .expect("the first transaction commits");

    assert!(
        matches!(
            &done,
            RefreshDone::Done {
                rows: WrittenRows::WholeDeclaration,
                schedule_set: ScheduleSetWrite::NotWritten {
                    cause: RefreshFailure::TimeLimitPassed { bound },
                    ..
                },
            } if *bound == CUT
        ),
        "{done:?}"
    );
    let (registrant, last_writer, _batches) = rows_beside_the_sets(&client).await;
    assert_eq!((registrant, last_writer), (live, live));
    held.rollback().await.expect("give the state row back");
    drop(cut_client);
    let repaired = refresh(&mut client, live, &billing).await;
    assert_eq!(repaired, wrote(WrittenRows::NoRow, Some("billing")));
    db.drop().await;
}

/// The duty of worker 5 when `last_writer` wrote last and `newest` is the newest
/// live worker; `tasks` and `schedule_set` have a registrant that is gone or
/// older.
fn duty(
    last_writer: LastWriter,
    newest: i32,
    tasks: &[&str],
    schedule_set: Option<&str>,
) -> RegistryDuty {
    RegistryOwner {
        this_worker_is_live: true,
        last_writer,
        newest_live_worker: Some(newest),
        tasks_to_write: tasks.iter().map(|task| (*task).to_owned()).collect(),
        schedule_set_to_write: schedule_set.map(str::to_owned),
    }
    .duty_of(5)
    .expect("worker 5 is live")
}

#[test]
fn the_duty_of_a_worker_follows_from_the_last_writer_and_the_newest_live_worker() {
    let (none, pay): (&[&str], &[&str]) = (&[], &["pay"]);
    let billing = Some("billing");
    let rows = RegistryDuty::TaskRows(vec!["pay".to_owned()]);
    let set = RegistryDuty::ScheduleSet("billing".to_owned());
    let rows_and_set = RegistryDuty::TaskRowsAndScheduleSet {
        tasks: vec!["pay".to_owned()],
        schedule_set: "billing".to_owned(),
    };
    let live = |worker_id| LastWriter::Live { worker_id };
    let gone = |since| LastWriter::Gone { since };
    let just_now = gone(Duration::ZERO);
    let almost = gone(REGISTRY_HANDOVER_TIME.saturating_sub(Duration::from_micros(1)));
    let long_ago = gone(REGISTRY_HANDOVER_TIME);
    let whole = RegistryDuty::WholeDeclaration;
    let left = RegistryDuty::LeftToTheNewestWorker;
    for (last_writer, newest, tasks, schedule_set, expected) in [
        (live(5), 5, none, None, RegistryDuty::Nothing),
        (live(9), 9, none, None, RegistryDuty::Nothing),
        (live(9), 9, pay, None, rows),
        (live(9), 9, none, billing, set),
        (live(9), 9, pay, billing, rows_and_set),
        (live(4), 5, none, None, whole.clone()),
        (live(4), 9, pay, billing, whole.clone()),
        (just_now, 5, pay, billing, whole.clone()),
        (just_now, 9, pay, billing, left.clone()),
        (almost, 9, none, None, left),
        (long_ago, 9, none, None, whole),
    ] {
        assert_eq!(
            duty(last_writer, newest, tasks, schedule_set),
            expected,
            "last writer {last_writer:?}, newest live worker {newest}, tasks {tasks:?}, \
             schedule set {schedule_set:?}"
        );
    }
}

/// A failover lost the registration of a worker, and the new primary gave its number to
/// another process, which is the newest live worker. The last writer is gone, so the
/// registry is the duty of that number: only the other process has it.
#[tokio::test]
async fn a_lost_registration_has_no_duty_under_its_reissued_number() {
    let db = crate::test_support::installed_database().await;
    let mut client = db.connect().await;
    let number = register(&mut client, &new_build()).await;
    let last_writer = register(&mut client, &old_build()).await;
    stopped(&client, last_writer, Duration::ZERO).await;
    let other = registration_on(&client, number).await;
    let lost = WorkerRegistration {
        booted_at: other.booted_at - Duration::from_micros(1),
        ..other
    };

    let read = {
        let pool = session_core_pool_for_test_url(db.url(), 1);
        read_registry_duty(&pool, StatementLog::Off, lost, &new_build()).await
    };
    let refused = do_registry_duty(&mut client, AMPLE, lost, &new_build(), None).await;

    assert!(
        matches!(
            read,
            Err(RegistrationError::WorkerNotRegistered { worker_id }) if worker_id == number
        ),
        "got {read:?}"
    );
    assert!(
        matches!(
            refused,
            Err(RefreshFailure::Registration(RegistrationError::WorkerNotRegistered {
                worker_id
            })) if worker_id == number
        ),
        "got {refused:?}"
    );
    assert_eq!(
        registry(&client).await,
        registry_of_the_old_build(last_writer),
        "the lost registration wrote nothing"
    );
    let _written = refresh(&mut client, number, &new_build()).await;
    assert_eq!(registry(&client).await, registry_of_the_new_build(number));
    db.drop().await;
}
