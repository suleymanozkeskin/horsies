//! Races of a schedule's fire against the writers of its definition: the
//! remove of a data schedule, the registration that changes or drops a code
//! schedule, and a code registration against a data create of one name.
//!
//! The fire, the remove and the registration take the schedule's state row
//! first; the registration and the create take the registry order lock
//! first. So whichever holds the row or the lock first commits first, and
//! the one that waited reads its result: a fire after a remove or a drop
//! makes no run, and the second writer of a name is refused by the owner of
//! the first.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;

use tokio_postgres::Client;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::support::{checkout_statement, pid_in};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::CodeScheduleDeclaration;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::registries::code_schedules::declare_code_schedules;
use perennial_core_store::broker::registries::RegistrationError;
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_slot, fire_schedule_slot_in_tx, get_schedule,
    remove_data_schedule, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    FireScheduleSlotOutcome, FireSlotOutcome, RemoveDataScheduleOutcome, RemoveDataScheduleRequest,
    ScheduleError, ScheduleOwner, ScheduleTarget,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The pattern of the schedules of these races, and the clock step past
/// their first fire time.
const EVERY: Duration = Duration::from_secs(60);
const PAST_FIRST_FIRE: Duration = Duration::from_secs(90);
/// A changed pattern of a code schedule.
const EVERY_CHANGED: Duration = Duration::from_secs(120);
/// The fire times that one fire takes in these races.
const FIRE_BATCH: usize = 1;
/// The id of a gate's uncommitted schedule name row: far above the ids that
/// the schedule name sequence gives in a test database.
const GATE_NAME_ID: i32 = 2_000_000_000;

fn task_target() -> ScheduleTarget {
    ScheduleTarget::Task {
        task_name: "plain_task".to_owned(),
        priority: None,
        deadline_after: None,
    }
}

fn code_schedule(name: &str, every: Duration) -> CodeScheduleDeclaration {
    let pattern = SchedulePattern::Interval(IntervalSchedule { every });
    CodeScheduleDeclaration::test_of_task(name, "plain_task", pattern)
}

/// The schedule name ids of a registration, by name.
type RegisteredSchedules = HashMap<String, i32>;

async fn register_all(
    fx: &TaskSendFixture,
    listed: Vec<CodeScheduleDeclaration>,
) -> Result<RegisteredSchedules, RegistrationError> {
    declare_code_schedules(fx.pool.url(), fx.ids.worker_id, listed).await
}

/// Registers the code schedules `names` (each every [`EVERY`]).
async fn register(
    fx: &TaskSendFixture,
    names: &[&str],
) -> Result<RegisteredSchedules, RegistrationError> {
    let listed = names.iter().map(|name| code_schedule(name, EVERY));
    register_all(fx, listed.collect()).await
}

/// The schedule id of `name` in a registration's answer.
fn id_of(registered: &RegisteredSchedules, name: &str) -> i32 {
    match registered.get(name) {
        Some(id) => *id,
        None => panic!("{name} is not in {registered:?}"),
    }
}

/// The names of the code schedules that have a definition.
async fn defined_schedules(observer: &Client) -> Vec<String> {
    observer
        .query_one(
            "SELECT ARRAY( \
                 SELECT n.name FROM perennial.perennial_schedule_definitions d \
                 JOIN perennial.perennial_schedule_names n USING (schedule_name_id) \
                 WHERE d.owner = 1 ORDER BY n.name \
             )",
            &[],
        )
        .await
        .expect("read the defined schedules")
        .get(0)
}

async fn create_request(fx: &TaskSendFixture, name: &str) -> CreateDataScheduleRequest {
    CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a race test".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule { every: EVERY }),
        timezone: "UTC".to_owned(),
        target: task_target(),
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    }
}

/// A data schedule `name`; returns its id.
async fn data_schedule(fx: &TaskSendFixture, name: &str) -> i32 {
    let request = create_request(fx, name).await;
    match create_data_schedule(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("create the schedule")
    {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
        | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
            panic!("expected a new schedule, got {other:?}")
        }
    }
}

async fn remove_request(fx: &TaskSendFixture, name: &str) -> RemoveDataScheduleRequest {
    RemoveDataScheduleRequest {
        name: name.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a race test".to_owned(),
    }
}

async fn fire(fx: &TaskSendFixture, schedule: i32) -> FireScheduleSlotOutcome {
    fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, FIRE_BATCH)
        .await
        .expect("the fire")
}

/// Whether `outcome` fired exactly one run.
fn fired_one(outcome: &FireScheduleSlotOutcome) -> bool {
    match outcome {
        FireScheduleSlotOutcome::Processed { slots, .. } => {
            matches!(slots.as_slice(), [FireSlotOutcome::Fired { .. }])
        }
        FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. } => false,
    }
}

async fn runs_of(observer: &Client, schedule: i32) -> i64 {
    count(
        observer,
        "SELECT count(*) FROM perennial.perennial_task_runs WHERE schedule_name_id = $1",
        &[&schedule],
    )
    .await
}

/// Runs `waiter` while a fire of `schedule` holds its state row with its
/// run written and not committed; commits the fire once `waiter` waits.
async fn beside_a_held_fire<T>(
    fx: &TaskSendFixture,
    observer: &Client,
    schedule: i32,
    waiter: impl Future<Output = T>,
) -> (FireScheduleSlotOutcome, T) {
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let scheduler = pid_in(&mut tx, deadline).await;
    let (fired, commits, _notify) =
        fire_schedule_slot_in_tx(&mut tx, StatementLog::Off, schedule, FIRE_BATCH, deadline)
            .await
            .expect("the fire");
    assert!(commits, "a fire that wrote a run commits");
    let (output, ()) = tokio::join!(waiter, async {
        let _waits = wait_until_blocked_by(observer, scheduler, LockWait::Row).await;
        tx.commit(deadline).await.expect("commit the fire");
    });
    (fired, output)
}

/// Runs `first` and then `second` behind a gate on the state row of
/// `schedule`: `first` waits for the gate, `second` waits behind `first`;
/// then the gate goes, so `first` holds the row first.
async fn behind_a_gate_in_order<A, B>(
    fx: &TaskSendFixture,
    observer: &Client,
    schedule: i32,
    first: impl Future<Output = A>,
    second: impl Future<Output = B>,
) -> (A, B) {
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let held = gate
        .query(
            "SELECT 1 FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1 FOR UPDATE",
            &[&schedule],
        )
        .await;
    assert_eq!(held.len(), 1, "the schedule has its state row");
    tokio::join!(first, async {
        let first = wait_until_blocked_by(observer, gate.pid(), LockWait::Row).await;
        let (second, ()) = tokio::join!(second, async {
            let _second_queues = wait_until_blocked_by(observer, first, LockWait::Row).await;
            gate.rollback().await;
        });
        second
    })
}

#[tokio::test]
async fn a_remove_that_waits_for_a_held_fire_applies_after_its_run_and_a_later_fire_makes_none() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let schedule = data_schedule(&fx, "nightly").await;
    let _now = fx.advance_clock(PAST_FIRST_FIRE).await;
    let remove = remove_request(&fx, "nightly").await;
    let (fired, removed) = beside_a_held_fire(
        &fx,
        &observer,
        schedule,
        remove_data_schedule(&fx.core, StatementLog::Off, &remove),
    )
    .await;
    assert!(fired_one(&fired), "got {fired:?}");
    assert!(
        matches!(removed, Ok(RemoveDataScheduleOutcome::Applied { .. })),
        "got {removed:?}"
    );
    let _later = fx.advance_clock(EVERY).await;
    let after = fire(&fx, schedule).await;
    assert_eq!(after, FireScheduleSlotOutcome::NotFoundOrRemoved);
    assert_eq!(runs_of(&observer, schedule).await, 1);
}

#[tokio::test]
async fn a_fire_that_waits_behind_a_remove_reads_no_definition_and_makes_no_run() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let schedule = data_schedule(&fx, "nightly").await;
    let _now = fx.advance_clock(PAST_FIRST_FIRE).await;
    let remove = remove_request(&fx, "nightly").await;
    let (removed, fired) = behind_a_gate_in_order(
        &fx,
        &observer,
        schedule,
        remove_data_schedule(&fx.core, StatementLog::Off, &remove),
        fire(&fx, schedule),
    )
    .await;
    assert!(
        matches!(removed, Ok(RemoveDataScheduleOutcome::Applied { .. })),
        "got {removed:?}"
    );
    assert_eq!(fired, FireScheduleSlotOutcome::NotFoundOrRemoved);
    assert_eq!(runs_of(&observer, schedule).await, 0);
}

#[tokio::test]
async fn a_create_that_waits_for_a_registration_of_the_same_name_is_refused_as_taken_by_the_code() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let kept = id_of(&register(&fx, &["kept"]).await.expect("register"), "kept");
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let _held = gate
        .query(
            "SELECT 1 FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1 FOR KEY SHARE",
            &[&kept],
        )
        .await;
    let create = create_request(&fx, "shared.name").await;
    let (registered, created) = tokio::join!(register(&fx, &["kept", "shared.name"]), async {
        let registration = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
        let (created, ()) = tokio::join!(
            create_data_schedule(&fx.core, StatementLog::Off, &create, None),
            async {
                let _create_waits =
                    wait_until_blocked_by(&observer, registration, LockWait::Advisory).await;
                gate.rollback().await;
            }
        );
        created
    });
    let registered = registered.expect("the registration");
    let _code_owned = id_of(&registered, "shared.name");
    assert!(
        matches!(
            created,
            Err(ScheduleError::ScheduleNameTaken {
                existing_owner: ScheduleOwner::Code,
                ..
            })
        ),
        "got {created:?}"
    );
}

#[tokio::test]
async fn a_registration_that_waits_for_a_create_of_the_same_name_is_refused_as_owned_by_data() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let _gated_name = gate
        .execute(
            "INSERT INTO perennial.perennial_schedule_names (schedule_name_id, name) VALUES ($1, $2)",
            &[&GATE_NAME_ID, &"shared.name"],
        )
        .await;
    let create = create_request(&fx, "shared.name").await;
    let (created, registered) = tokio::join!(
        create_data_schedule(&fx.core, StatementLog::Off, &create, None),
        async {
            let creator = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
            let (registered, ()) = tokio::join!(register(&fx, &["shared.name"]), async {
                let _registration_waits =
                    wait_until_blocked_by(&observer, creator, LockWait::Advisory).await;
                gate.rollback().await;
            });
            registered
        }
    );
    assert!(
        matches!(created, Ok(CreateDataScheduleOutcome::Applied { .. })),
        "got {created:?}"
    );
    assert!(
        matches!(
            registered,
            Err(RegistrationError::ScheduleNameOwnedByData { .. })
        ),
        "got {registered:?}"
    );
}

#[tokio::test]
async fn a_registration_that_changes_a_pattern_waits_for_a_held_fire_which_fires_the_pattern_it_read(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let schedule = id_of(
        &register(&fx, &["nightly"]).await.expect("register"),
        "nightly",
    );
    let _now = fx.advance_clock(PAST_FIRST_FIRE).await;
    let changed = vec![code_schedule("nightly", EVERY_CHANGED)];
    let (fired, registered) =
        beside_a_held_fire(&fx, &observer, schedule, register_all(&fx, changed)).await;
    let (fire_time, next) = match &fired {
        FireScheduleSlotOutcome::Processed {
            slots,
            next_fire_at,
            ..
        } => match slots.as_slice() {
            [FireSlotOutcome::Fired { fire_time, .. }] => (*fire_time, *next_fire_at),
            other => panic!("expected one fired run, got {other:?}"),
        },
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a fire, got {other:?}")
        }
    };
    let held_pattern = chrono::Duration::from_std(EVERY).expect("a pattern step");
    assert_eq!(
        next,
        fire_time + held_pattern,
        "the fire used the pattern it read"
    );
    let _registered = registered.expect("the registration");
    let record = get_schedule(&fx.core, StatementLog::Off, "nightly")
        .await
        .expect("read the schedule");
    assert!(
        matches!(
            &record.pattern,
            SchedulePattern::Interval(IntervalSchedule { every }) if *every == EVERY_CHANGED
        ),
        "the row holds the registered pattern: {:?}",
        record.pattern
    );
    assert_eq!(runs_of(&observer, schedule).await, 1);
}

#[tokio::test]
async fn a_registration_that_waits_for_a_held_fire_of_a_schedule_it_no_longer_lists_drops_it_after_the_run(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let first = register(&fx, &["daily", "kept", "nightly"])
        .await
        .expect("register");
    let nightly = id_of(&first, "nightly");
    let _now = fx.advance_clock(PAST_FIRST_FIRE).await;
    let (fired, registered) =
        beside_a_held_fire(&fx, &observer, nightly, register(&fx, &["kept"])).await;
    assert!(fired_one(&fired), "got {fired:?}");
    let _registered = registered.expect("the registration");
    assert_eq!(defined_schedules(&observer).await, ["kept"]);
    let _later = fx.advance_clock(EVERY).await;
    assert_eq!(
        fire(&fx, nightly).await,
        FireScheduleSlotOutcome::NotFoundOrRemoved
    );
    assert_eq!(runs_of(&observer, nightly).await, 1);
}

#[tokio::test]
async fn a_fire_that_waits_behind_a_registration_that_drops_its_schedule_makes_no_run() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let first = register(&fx, &["daily", "kept", "nightly"])
        .await
        .expect("register");
    let (daily, kept) = (id_of(&first, "daily"), id_of(&first, "kept"));
    let _now = fx.advance_clock(PAST_FIRST_FIRE).await;
    let (registered, fired) = behind_a_gate_in_order(
        &fx,
        &observer,
        daily,
        register(&fx, &["kept"]),
        fire(&fx, daily),
    )
    .await;
    let _registered = registered.expect("the registration");
    assert_eq!(defined_schedules(&observer).await, ["kept"]);
    assert_eq!(fired, FireScheduleSlotOutcome::NotFoundOrRemoved);
    assert_eq!(runs_of(&observer, daily).await, 0);
    assert!(
        fired_one(&fire(&fx, kept).await),
        "the listed schedule fires"
    );
}
