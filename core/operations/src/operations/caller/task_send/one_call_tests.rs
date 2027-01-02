//! Tests of the send in a transaction that the core does not end, by one call of the function
//! of the schema: it leaves what the statements of that send leave, it is one round trip, and
//! when it writes nothing the statements answer.
//!
//! A transaction at REPEATABLE READ shows the other way: the function writes nothing there.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use super::tests::{config, connected, count_runs, item, name};
use super::{CallerSendAnswer, SendTaskInCaller};
use crate::operations::caller::test_adapter::{TestCallerTransaction, TestDriverError};
use crate::operations::sends::task_send::made_with::MadeWith;
use crate::operations::sends::task_send::SendTask;
use crate::operations::{dispatch, dispatch_caller, CallMode};
use perennial_core_db::db::send_defaults_cache::{QueueOfTask, RouteOnQueue, TaskSendDefaults};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::core::SendOnce;
use perennial_core_model::refusal::{Refusal, RefusalCode};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::installation::{
    read_installation_on, reset_installation_on, InstallationReset, RecordedInstallation,
};
use perennial_core_store::broker::outbox::HeldCallOrigin;
use perennial_core_store::history::enqueue::{
    DeclaredRunLimitBinding, OptionSource, TaskSendDeadline, TaskSendDue, TaskSendItem,
    TaskSendTrace,
};
use perennial_core_store::history::rerun::{CallerResult, CallerStatement, CallerTransaction};
use perennial_core_store::test_support::registry_reads::{defaults_of, of_an_older_registry};
use perennial_core_store::test_support::sent_rows::{left_for_the_run, owed_doorbells};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The statement that calls the function.
const ONE_CALL: &str = "enqueue_send_one_item_by_function";

/// The first statement of the send by statements.
const FIRST_OF_THE_STATEMENTS: &str = "caller_read_clock";

/// The isolation level of the caller's transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Level {
    ReadCommitted,
    /// The function writes nothing here.
    RepeatableRead,
}

/// A caller's transaction that keeps the names of the statements that ran on it.
struct Named {
    inner: TestCallerTransaction,
    names: Vec<&'static str>,
}

impl Named {
    async fn begin(url: &str, level: Level) -> Self {
        let inner = TestCallerTransaction::begin(url).await;
        match level {
            Level::ReadCommitted => {}
            Level::RepeatableRead => inner
                .client()
                .batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .await
                .expect("set the level of the caller's transaction"),
        }
        Self {
            inner,
            names: Vec::new(),
        }
    }
}

impl CallerTransaction for Named {
    type Error = TestDriverError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, TestDriverError> {
        self.names.push(statement.name());
        self.inner.run(statement).await
    }

    fn sql_state(error: &TestDriverError) -> SqlStateOf {
        TestCallerTransaction::sql_state(error)
    }
}

/// The send of `item` from `origin`, prepared with a read of the registry of `fixture`, and the
/// id of its run.
async fn send_of(
    fixture: &TaskSendFixture,
    item: &TaskSendItem,
    origin: HeldCallOrigin,
) -> (Uuid, SendTaskInCaller) {
    let read = defaults_of(&fixture.pool, &item.task_name).await;
    let send = SendTask::prepare_read(item, &config(), read).expect("prepares");
    let id = send.task_run_id().uuid();
    (id, SendTaskInCaller::new(send, name()).with_origin(origin))
}

async fn run(
    on: &Connected,
    send: SendTaskInCaller,
    caller: &mut Named,
) -> Result<CallerSendAnswer, Refusal> {
    dispatch_caller(on, send, caller, &FaultSeam::Production).await
}

/// A client that sends no notice that a commit owes, so a test can count them.
async fn client_of(fixture: &TaskSendFixture) -> Connected {
    let on = connected(fixture).await;
    let pools = on.open_pools().expect("the pools of the client");
    pools.hold_the_pump_for_test();
    on
}

/// Gives the database of `fixture` a new installation id.
async fn reset_installation(fixture: &TaskSendFixture) {
    let stored = read_installation_on(&fixture.core)
        .await
        .expect("read the id");
    let RecordedInstallation::Recorded(stored) = stored else {
        panic!("a test database records its installation, got {stored:?}");
    };
    let reset = reset_installation_on(&fixture.core, stored)
        .await
        .expect("reset the id");
    assert!(
        matches!(reset, InstallationReset::Reset { .. }),
        "{reset:?}"
    );
}

/// What a send left, and the statements that it took on the caller's connection.
#[derive(Debug, PartialEq, Eq)]
struct Sent {
    rows: String,
    owed: i64,
}

/// Sends `item` from `origin` in a transaction at `level`, which commits.
async fn sent(
    (on, fixture): (&Connected, &TaskSendFixture),
    level: Level,
    (item, origin): (&TaskSendItem, HeldCallOrigin),
) -> (Sent, Vec<&'static str>) {
    let reader = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    let mut caller = Named::begin(fixture.pool.url(), level).await;
    let (id, send) = send_of(fixture, item, origin).await;
    let owed_before = owed_doorbells(&reader).await;
    let answer = run(on, send, &mut caller).await;
    assert!(answer.is_ok(), "{level:?}: {answer:?}");
    assert_eq!(
        count_runs(fixture, id).await,
        0,
        "the caller has not committed"
    );
    caller.inner.commit().await;
    let sent = Sent {
        rows: left_for_the_run(&reader, id).await,
        owed: owed_doorbells(&reader).await - owed_before,
    };
    (sent, caller.names)
}

/// The items of each case, with no key and no run limit.
fn cases(fixture: &TaskSendFixture) -> Vec<(&'static str, TaskSendItem)> {
    let plain = || item(fixture, "plain_task", b"{\"a\":1}");
    let hour = Duration::from_secs(3_600);
    vec![
        ("plain", plain()),
        (
            "traced, with its own options",
            TaskSendItem {
                trace: Some(TaskSendTrace {
                    trace_id: Uuid::from_u128(7),
                    trace_carrier: "00-1-2-01".to_owned(),
                }),
                priority: 9,
                max_attempts: 3,
                ..plain()
            },
        ),
        (
            "on a queue that the task may use",
            TaskSendItem {
                queue_override: Some("secondary".to_owned()),
                ..plain()
            },
        ),
        (
            "after a delay, with a deadline",
            TaskSendItem {
                due: TaskSendDue::AfterDelay(hour),
                deadline: Some(TaskSendDeadline::AfterDue {
                    duration: hour * 2,
                    scope: DeadlineScope::BeforeEveryAttempt,
                }),
                ..plain()
            },
        ),
    ]
}

/// One call leaves what the statements leave: the same rows, one feed event and one owed
/// doorbell. It is one statement on the connection of the caller. That holds for a send of an app
/// and for a send of a recorded step of a durable function.
#[tokio::test]
async fn a_send_by_one_call_leaves_what_the_statements_leave() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    let durable = HeldCallOrigin::DurableRun {
        workflow_run_id: Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0051),
        step_seq: 4,
    };
    for origin in [HeldCallOrigin::Caller, durable] {
        for (case, item) in cases(&fixture) {
            let at = (&on, &fixture);
            let (by_statements, names) = sent(at, Level::RepeatableRead, (&item, origin)).await;
            assert_eq!(names[..2], [ONE_CALL, FIRST_OF_THE_STATEMENTS], "{case}");

            let (by_one_call, names) = sent(at, Level::ReadCommitted, (&item, origin)).await;

            assert_eq!(names, [ONE_CALL], "{case}, {origin:?}");
            assert_eq!(by_one_call, by_statements, "{case}, {origin:?}");
            assert_eq!(by_one_call.owed, 1, "{case}");
            assert!(
                by_one_call.rows.contains("\"events\": 1"),
                "{by_one_call:?}"
            );
        }
    }
}

/// The run of one call commits and rolls back with the transaction of the caller.
#[tokio::test]
async fn a_send_by_one_call_rolls_back_with_the_caller() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    let plain = item(&fixture, "plain_task", b"1");
    let (id, send) = send_of(&fixture, &plain, HeldCallOrigin::Caller).await;
    let mut caller = Named::begin(fixture.pool.url(), Level::ReadCommitted).await;

    let answer = run(&on, send, &mut caller).await;
    caller.inner.rollback().await;

    assert!(answer.is_ok(), "{answer:?}");
    assert_eq!(caller.names, [ONE_CALL]);
    assert_eq!(count_runs(&fixture, id).await, 0);
}

/// A client whose pool knows the retention classes sends a run that is kept for ever by one
/// call. The function alone does not take such a class for a sender that does not know it: its
/// partitions may not exist yet.
#[tokio::test]
async fn a_run_that_is_kept_for_ever_goes_by_one_call_when_the_client_knows_its_class() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    let kept = TaskSendItem {
        retention_class_id: fixture.forever_class,
        ..item(&fixture, "plain_task", b"1")
    };
    let at = (&on, &fixture);
    let (first, names) = sent(at, Level::ReadCommitted, (&kept, HeldCallOrigin::Caller)).await;
    assert_eq!(names[..2], [ONE_CALL, FIRST_OF_THE_STATEMENTS]);
    let own = SendTask::prepare(&kept, &config()).expect("prepares");
    let _reads_the_class = dispatch(&on, own, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("a send on the own pool");

    let (then, names) = sent(at, Level::ReadCommitted, (&kept, HeldCallOrigin::Caller)).await;

    assert_eq!(names, [ONE_CALL]);
    assert_eq!(then, first);
}

/// A send with a key is held, and one with a run limit waits for its place: the function takes
/// neither, so it is not called.
#[tokio::test]
async fn a_send_with_a_key_or_a_run_limit_does_not_call_the_function() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    let keyed = TaskSendItem {
        once: Some(SendOnce::new("one", 3_600).expect("a key")),
        ..item(&fixture, "plain_task", b"1")
    };
    let limited = TaskSendItem {
        declared_run_limit: Some(DeclaredRunLimitBinding::whole("wait_whole")),
        ..item(&fixture, "wait_whole_task", b"1")
    };
    for sent in [keyed, limited] {
        let mut caller = Named::begin(fixture.pool.url(), Level::ReadCommitted).await;
        let (_id, send) = send_of(&fixture, &sent, HeldCallOrigin::Caller).await;
        let _answer = run(&on, send, &mut caller).await;
        assert!(!caller.names.contains(&ONE_CALL), "{:?}", caller.names);
        caller.inner.rollback().await;
    }
}

/// The database got another installation id after the client read it, as a restored copy does. The
/// function compares the id that the client knows and writes nothing. The statements make the
/// client read the id again, so the next send is one call.
#[tokio::test]
async fn the_function_writes_nothing_on_an_installation_that_the_client_does_not_know() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    reset_installation(&fixture).await;
    let at = (&on, &fixture);
    let plain = item(&fixture, "plain_task", b"1");

    let (first, names) = sent(at, Level::ReadCommitted, (&plain, HeldCallOrigin::Caller)).await;
    assert_eq!(names[..2], [ONE_CALL, FIRST_OF_THE_STATEMENTS]);
    let (then, names) = sent(at, Level::ReadCommitted, (&plain, HeldCallOrigin::Caller)).await;

    assert_eq!(names, [ONE_CALL]);
    assert_eq!(then, first);
}

/// The client compares no time with the latest one that every client reads, in the year 2255,
/// because it does not know the time of the call. The function compares the due time and the
/// deadline and writes nothing, and the statements name the refusal.
#[tokio::test]
async fn the_function_writes_no_run_with_a_time_that_not_every_client_reads() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    let after_2255 = Duration::from_secs(240 * 365 * 86_400);
    let due_then = TaskSendItem {
        due: TaskSendDue::AfterDelay(after_2255),
        ..item(&fixture, "plain_task", b"1")
    };
    let ends_then = TaskSendItem {
        deadline: Some(TaskSendDeadline::AfterDue {
            duration: after_2255,
            scope: DeadlineScope::BeforeFirstAttempt,
        }),
        ..item(&fixture, "plain_task", b"1")
    };
    for (late, sent) in [("the due time", due_then), ("the deadline", ends_then)] {
        let mut caller = Named::begin(fixture.pool.url(), Level::ReadCommitted).await;
        let (id, send) = send_of(&fixture, &sent, HeldCallOrigin::Caller).await;

        let answer = run(&on, send, &mut caller).await;
        caller.inner.commit().await;

        let refused = answer.expect_err(late);
        assert_eq!(
            refused.kind.code(),
            RefusalCode::DueTimeOverMaximum,
            "{late}"
        );
        assert_eq!(
            caller.names[..2],
            [ONE_CALL, FIRST_OF_THE_STATEMENTS],
            "{late}"
        );
        assert_eq!(count_runs(&fixture, id).await, 0, "{late}");
    }
}

/// What a process remembers of `plain_task` from a registry before that of `fixture`: other ids
/// and options.
fn old_defaults(fixture: &TaskSendFixture) -> TaskSendDefaults {
    TaskSendDefaults {
        task_name_id: 1_000_000,
        options_id: 1_000_000,
        max_attempts: 7,
        retention_class_id: Some(fixture.period_30d_class),
        own_queue: QueueOfTask {
            priority: 77,
            route: RouteOnQueue::Registered {
                route_id: 1_000_000,
            },
        },
        ..of_an_older_registry(&fixture.plain_task)
    }
}

/// A send of `task` that leaves its options out, made with `remembered`.
fn remembered_send(
    fixture: &TaskSendFixture,
    task: &str,
    remembered: TaskSendDefaults,
) -> SendTask {
    let left_out = TaskSendItem {
        priority: remembered.own_queue.priority,
        priority_source: OptionSource::Definition,
        max_attempts: remembered.max_attempts,
        retention_class_id: fixture.period_30d_class,
        retention_source: OptionSource::Definition,
        ..item(fixture, task, b"1")
    };
    let made_with = MadeWith::of([&left_out], remembered);
    SendTask::prepare_remembered(&left_out, &config(), made_with).expect("prepares")
}

/// The registry changed after the process remembered the options of the task. The function
/// compares its digest and writes nothing. The send then takes the options that the registry gives
/// now.
#[tokio::test]
async fn a_send_with_old_remembered_options_takes_the_options_of_the_registry() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    let send = remembered_send(&fixture, "plain_task", old_defaults(&fixture));
    let id = send.task_run_id().uuid();
    let mut caller = Named::begin(fixture.pool.url(), Level::ReadCommitted).await;

    let answer = run(&on, SendTaskInCaller::new(send, name()), &mut caller).await;
    caller.inner.commit().await;

    assert!(answer.is_ok(), "{answer:?}");
    assert_eq!(caller.names[..2], [ONE_CALL, FIRST_OF_THE_STATEMENTS]);
    let reader = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    let row = reader
        .query_one(
            "SELECT t.priority = q.priority, t.max_attempts < 7, \
                    t.retention_class_id = coalesce(n.retention_class_id, t.retention_class_id) \
             FROM perennial.perennial_task_runs t \
             JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id \
             JOIN perennial.perennial_queues q ON q.queue_id = n.queue_id WHERE t.id = $1",
            &[&id],
        )
        .await
        .expect("the run");
    let of_the_registry: [bool; 3] = [row.get(0), row.get(1), row.get(2)];
    assert_eq!(of_the_registry, [true; 3]);
}

/// The process remembers a task that the registry has no more. The send is refused, and the pool
/// forgets the task: the next call reads the registry first and does not try the function.
#[tokio::test]
async fn a_task_that_the_registry_refuses_is_not_remembered_any_more() {
    let fixture = TaskSendFixture::new().await;
    let on = client_of(&fixture).await;
    let pools = on.open_pools().expect("the pools of the client");
    let memory = pools.main().send_defaults();
    let remembered = TaskSendDefaults {
        task_name: "removed_task".into(),
        ..old_defaults(&fixture)
    };
    memory.remember(&remembered);
    let send = remembered_send(&fixture, "removed_task", remembered);
    let mut caller = Named::begin(fixture.pool.url(), Level::ReadCommitted).await;

    let answer = run(&on, SendTaskInCaller::new(send, name()), &mut caller).await;
    caller.inner.rollback().await;

    let refused = answer.expect_err("the registry has no such task");
    assert_eq!(refused.kind.code(), RefusalCode::TaskNotRegistered);
    assert_eq!(caller.names, [ONE_CALL]);
    assert_eq!(memory.find("removed_task", &[]), None);
}
