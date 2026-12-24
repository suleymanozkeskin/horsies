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
    do_registry_duty, read_registry_duty, LastWriter, RegistryDuty, RegistryOwner,
    REGISTRY_HANDOVER_TIME,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::tests::{
    empty_request, queued_task, simple_workflow, uncapped_queue,
};
use crate::broker::registries::{
    register_worker, CodeScheduleDeclaration, CodeSchedules, ExecutionMode, QueueDeclaration,
    RegistrationError, RegistrationRequest, RetentionKind, RunLimitBinding, RunLimitDeclaration,
    RunLimitScope, RunLimitWhenFull, ScheduleSetDeclaration, ScheduleTargetSpec, SignalDeclaration,
    WorkflowForm, REGISTRY_ORDER_LOCK_KEY1, REGISTRY_ORDER_LOCK_KEY2,
};
use crate::broker::schedules::{pause_schedule, PauseScheduleRequest};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::test_support::TestDatabase;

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
        pattern: crate::core::SchedulePattern::Hourly(crate::core::HourlySchedule {
            minute: 0,
            second: 0,
        }),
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
                 (SELECT registered_by FROM horsies.horsies_cluster_settings), \
                 t.registered_by, \
                 q.name, \
                 ( \
                     SELECT p.permit_limit FROM horsies.horsies_queue_permit_pools p \
                     JOIN horsies.horsies_queues c ON c.queue_id = p.queue_id \
                     WHERE c.name = $2 \
                 ), \
                 (SELECT buffer_limit FROM horsies.horsies_signal_names WHERE name = 'paid'), \
                 ARRAY( \
                     SELECT n.name FROM horsies.horsies_schedule_definitions d \
                     JOIN horsies.horsies_schedule_state s USING (schedule_name_id) \
                     JOIN horsies.horsies_schedule_names n USING (schedule_name_id) \
                     WHERE d.owner = 1 ORDER BY n.name \
                 ) \
             FROM horsies.horsies_task_names t \
             JOIN horsies.horsies_queues q ON q.queue_id = t.queue_id \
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
            "UPDATE horsies.horsies_workers \
             SET alive_at = horsies.horsies_now() - interval '1 hour', \
                 stopped_at = horsies.horsies_now() - $2::bigint * interval '1 second' \
             WHERE worker_id = $1",
            &[&worker_id, &seconds],
        )
        .await
        .expect("stop the worker");
    assert_eq!(changed, 1);
}

async fn refresh(
    client: &mut Client,
    worker_id: i32,
    request: &RegistrationRequest,
) -> RegistryDuty {
    do_registry_duty(client, worker_id, request, None)
        .await
        .expect("a refresh of a live worker")
}

#[tokio::test]
async fn a_late_start_of_an_old_build_counts_only_while_its_worker_lives() {
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let new = register(&mut client, &new_build()).await;
    let old = register(&mut client, &old_build()).await;

    let while_old_lives = refresh(&mut client, new, &new_build()).await;
    assert_eq!(while_old_lives, RegistryDuty::Nothing);
    assert_eq!(
        registry(&client).await,
        registry_of_the_old_build(old),
        "the newest registration of a live worker counts"
    );

    stopped(&client, old, Duration::ZERO).await;
    let after_old_stopped = refresh(&mut client, new, &new_build()).await;

    assert_eq!(after_old_stopped, RegistryDuty::WholeDeclaration);
    assert_eq!(registry(&client).await, registry_of_the_new_build(new));
    db.drop().await;
}

#[tokio::test]
async fn a_worker_of_the_old_build_leaves_the_registry_to_a_live_worker_of_the_new_build() {
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let old = register(&mut client, &old_build()).await;
    let first_new = register(&mut client, &new_build()).await;
    let last_new = register(&mut client, &new_build()).await;
    stopped(&client, last_new, Duration::ZERO).await;

    let of_the_old = refresh(&mut client, old, &old_build()).await;
    assert_eq!(of_the_old, RegistryDuty::LeftToTheNewestWorker);
    assert_eq!(registry(&client).await, registry_of_the_new_build(last_new));

    let of_the_new = refresh(&mut client, first_new, &new_build()).await;
    assert_eq!(of_the_new, RegistryDuty::WholeDeclaration);
    assert_eq!(
        registry(&client).await,
        registry_of_the_new_build(first_new)
    );

    let again = refresh(&mut client, old, &old_build()).await;
    assert_eq!(again, RegistryDuty::Nothing);
    db.drop().await;
}

#[tokio::test]
async fn a_scale_in_of_the_last_registrant_is_one_write_and_then_no_worker_writes() {
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let first = register(&mut client, &new_build()).await;
    let second = register(&mut client, &new_build()).await;
    let last = register(&mut client, &new_build()).await;
    stopped(&client, last, Duration::ZERO).await;

    let written = refresh(&mut client, second, &new_build()).await;

    assert_eq!(written, RegistryDuty::WholeDeclaration);
    assert_eq!(
        registry(&client).await,
        registry_of_the_new_build(second),
        "a live worker is the registrant of equal values too"
    );
    for worker in [first, second] {
        let later = refresh(&mut client, worker, &new_build()).await;
        assert_eq!(later, RegistryDuty::Nothing, "worker {worker}");
    }
    db.drop().await;
}

#[tokio::test]
async fn an_older_worker_writes_after_the_handover_time_and_a_newer_one_takes_the_registry_back() {
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let old = register(&mut client, &old_build()).await;
    let new = register(&mut client, &new_build()).await;
    let last = register(&mut client, &new_build()).await;
    // `new` is live and does not refresh, as a worker that drains.
    let almost = REGISTRY_HANDOVER_TIME.saturating_sub(Duration::from_secs(5));
    stopped(&client, last, almost).await;
    let early = refresh(&mut client, old, &old_build()).await;
    assert_eq!(early, RegistryDuty::LeftToTheNewestWorker);

    stopped(&client, last, REGISTRY_HANDOVER_TIME).await;
    let late = refresh(&mut client, old, &old_build()).await;
    assert_eq!(late, RegistryDuty::WholeDeclaration);
    assert_eq!(registry(&client).await, registry_of_the_old_build(old));

    let taken_back = refresh(&mut client, new, &new_build()).await;
    assert_eq!(taken_back, RegistryDuty::WholeDeclaration);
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
             FROM horsies.horsies_schedule_names n \
             JOIN horsies.horsies_schedule_state s USING (schedule_name_id) \
             LEFT JOIN horsies.horsies_schedule_definitions d USING (schedule_name_id) \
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
            "UPDATE horsies.horsies_schedule_state \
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
    let db = TestDatabase::create().await;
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

    assert_eq!(duty, RegistryDuty::WholeDeclaration);
    assert_eq!(nightly(&client).await, Some(paused));
    db.drop().await;
}

#[tokio::test]
async fn a_schedule_that_a_later_start_lists_again_keeps_its_pause_and_fires_from_that_start_on() {
    let db = TestDatabase::create().await;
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
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let older = register(&mut client, &old_build()).await;
    let new = register(&mut client, &new_build()).await;
    let late_old = register(&mut client, &old_build()).await;
    let other = register(&mut client, &other_service()).await;
    stopped(&client, late_old, Duration::ZERO).await;
    let its_task_and_its_set = RegistryDuty::TaskRowsAndScheduleSet {
        tasks: vec![TASK.to_owned()],
        schedule_set: "test-set".to_owned(),
    };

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
        assert_eq!(later, RegistryDuty::Nothing, "worker {worker}");
    }
    db.drop().await;
}

#[tokio::test]
async fn two_workers_that_write_at_the_same_time_leave_the_registry_to_the_newer_one() {
    let db = TestDatabase::create().await;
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

    assert_eq!(of_the_newer, RegistryDuty::WholeDeclaration);
    assert!(
        matches!(
            of_the_older,
            RegistryDuty::WholeDeclaration | RegistryDuty::Nothing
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
/// snapshot for a transaction.
#[tokio::test]
async fn two_registrations_at_once_pass_with_repeatable_read_as_the_default_of_the_server() {
    let db = TestDatabase::create().await;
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
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let live = register(&mut client, &new_build()).await;
    let gone = register(&mut client, &old_build()).await;
    stopped(&client, gone, Duration::ZERO).await;

    // The run limit of a task never changes: the stored task has none.
    let conflicting = new_build_with_a_limited_task();
    let refused = do_registry_duty(&mut client, live, &conflicting, None).await;

    assert!(
        matches!(refused, Err(RegistrationError::TaskRunLimitConflict { .. })),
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
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let gone = register(&mut client, &new_build()).await;
    stopped(&client, gone, Duration::ZERO).await;

    let not_live = do_registry_duty(&mut client, gone, &old_build(), None).await;
    let unknown = gone + 1_000;
    let not_registered = do_registry_duty(&mut client, unknown, &old_build(), None).await;

    assert!(
        matches!(not_live, Err(RegistrationError::WorkerNotLive { worker_id }) if worker_id == gone),
        "got {not_live:?}"
    );
    assert!(
        matches!(
            not_registered,
            Err(RegistrationError::WorkerNotRegistered { worker_id }) if worker_id == unknown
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
                 SELECT n.name FROM horsies.horsies_schedule_definitions d \
                 JOIN horsies.horsies_schedule_names n USING (schedule_name_id) \
                 WHERE d.schedule_set = c.name ORDER BY n.name \
             ) FROM horsies.horsies_schedule_sets c ORDER BY c.name",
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
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let new_billing = service("billing", &["invoices", "dunning"]);
    let old_billing = service("billing", &["invoices", "letters"]);
    let reports = service("reports", &["weekly"]);
    let live = register(&mut client, &new_billing).await;
    let late = register(&mut client, &old_billing).await;
    let newest = register(&mut client, &reports).await;

    let while_late_lives = refresh(&mut client, live, &new_billing).await;
    assert_eq!(while_late_lives, RegistryDuty::Nothing);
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
    assert_eq!(of_the_other_service, RegistryDuty::Nothing);
    let after = refresh(&mut client, live, &new_billing).await;

    assert_eq!(
        after,
        RegistryDuty::TaskRowsAndScheduleSet {
            tasks: vec!["billing.task".to_owned()],
            schedule_set: "billing".to_owned(),
        }
    );
    assert_eq!(
        stored_sets(&client).await,
        [
            stored_set("billing", live, &["dunning", "invoices"]),
            of_reports,
        ]
    );
    let again = refresh(&mut client, live, &new_billing).await;
    assert_eq!(again, RegistryDuty::Nothing);
    db.drop().await;
}

/// An old build that lists the schedules and a new build whose set is empty:
/// the empty set is a fact that comes back too.
#[tokio::test]
async fn an_empty_set_comes_back_after_a_late_old_build_filled_it() {
    let db = TestDatabase::create().await;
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
        read_registry_duty(&pool, StatementLog::Off, live, &empty)
            .await
            .expect("read the duty of a live worker")
    };
    let of_no_set = refresh(&mut client, newest, &other_service()).await;
    let done = refresh(&mut client, live, &empty).await;

    let the_set = RegistryDuty::ScheduleSet("billing".to_owned());
    assert_eq!(read, the_set, "the read with no lock gives the same duty");
    assert_eq!(done, the_set);
    assert_eq!(
        of_no_set,
        RegistryDuty::Nothing,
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
#[tokio::test]
async fn a_set_with_a_name_that_another_set_took_is_refused_and_writes_nothing() {
    let db = TestDatabase::create().await;
    let mut client = db.connect().await;
    let billing = service("billing", &["invoices"]);
    let live = register(&mut client, &billing).await;
    let late = register(&mut client, &service("billing", &[])).await;
    let newest = register(&mut client, &service("reports", &["invoices"])).await;
    stopped(&client, late, Duration::ZERO).await;

    let refused = do_registry_duty(&mut client, live, &billing, None).await;

    assert!(
        matches!(
            &refused,
            Err(RegistrationError::ScheduleNameOwnedByOtherSet { name, declared_set, owner_set })
                if name == "invoices" && declared_set == "billing" && owner_set == "reports"
        ),
        "got {refused:?}"
    );
    assert_eq!(
        stored_sets(&client).await,
        [
            stored_set("billing", late, &[]),
            stored_set("reports", newest, &["invoices"]),
        ]
    );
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
