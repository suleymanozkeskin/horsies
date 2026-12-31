//! Live PostgreSQL tests of the transactions that owe their permit returns
//! (`PooledConnection::begin_owing_permit_returns`), under a cluster cap with
//! one stripe.
//!
//! - The transaction itself: no statement of it locks a stripe; its commit
//!   returns every permit that it owes; a rollback, also to a savepoint, takes
//!   back what was owed after it; a refused commit writes nothing and leaves a
//!   connection with no open transaction; a begin that was not sent keeps its
//!   connection; the begin and the commit are one round trip each.
//! - A database step whose body resets every setting of the session: a return in
//!   the end of the step is still owed up to the commit command, and a return that
//!   is owed before the body is made before it, so the reset loses none.
//! - The writers of the engine that send several statements: each one waits for
//!   a held stripe in its commit command and in no statement before it, and the
//!   permits in use equal the entries that hold a stripe after it. A run that
//!   ends more task runs than one batch holds is in
//!   `sql_tests/v57/races/several_end_batches.rs`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::kept_claim_tests::{
    both_end, claim_waiting_attempts, durable_workflow, two_steps_side_by_side, StripeHolder,
    DURABLE, PAST_THE_LEASE,
};
use super::permit_return_tests::{
    claim_one_attempt, each_of, locked_stripes, use_of_each_pool, with_two_due_steps,
};
use perennial_core_db::db::{
    IsolationLevel, ParameterType, PooledConnection, RefusalCause, SqlScript, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_durable::durable::database_step::{
    run_script_after_a_body, scripts_around_a_body,
};
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable::wake_up::BeginWakeUpOutcome;
use perennial_core_durable::durable::{
    run_durable_wake_up, DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTarget,
    DatabaseStepTx, DurableBodyResult, DurableContext, DurableRunOptions, DurableStepOutcome,
    DurableTaskRequest, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, read_task_run_inputs, BeginAttemptItem, BeginAttemptOutcome,
    ClaimedAttempt, TaskRunInputKey,
};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// A graph with an end hook: the end of its run sends more statements after the
/// function that returns the permit of the wake-up.
const HOOKED: &str = "wf.hooked";

/// The name that only the commit command of these transactions has in its text.
const RETURN_AT_THE_COMMIT: &str = "perennial_return_owed_permits";

/// Cancels a run, and asks its running steps to stop.
const CANCEL: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::IncludeRunning,
};

static RELEASE_CLAIM: TypedStatement = TypedStatement::new(
    "test_release_claim",
    "SELECT perennial.perennial_release_attempt($1, $2, $3) AS outcome",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static BACKEND_PID: TypedStatement =
    TypedStatement::new("test_backend_pid", "SELECT pg_backend_pid() AS pid", &[]);

static RETURN_OWED: TypedStatement = TypedStatement::new(
    "test_return_owed",
    "SELECT perennial.perennial_return_owed_permits() AS returned",
    &[],
);

/// Returns two permits of the cluster in 3,000 calls, so in a list that is
/// longer than the text that the function keeps without a sum.
static RETURN_TWO_IN_MANY_CALLS: TypedStatement = TypedStatement::new(
    "test_return_two_in_many_calls",
    "WITH returned AS MATERIALIZED ( \
         SELECT perennial.perennial_return_permits( \
                    ARRAY[p.pool_id], ARRAY[1::smallint], \
                    ARRAY[CASE WHEN g.n IN (1, 3000) THEN 1 ELSE 0 END]) \
         FROM perennial.perennial_queue_permit_pools p \
         CROSS JOIN generate_series(1, 3000) AS g(n) \
         WHERE p.kind = 2 \
     ) \
     SELECT count(*) AS calls FROM returned",
    &[],
);

/// Returns more permits than the stripe has: its CHECK refuses the return.
static RETURN_TOO_MANY: TypedStatement = TypedStatement::new(
    "test_return_too_many",
    "SELECT perennial.perennial_return_permits(ARRAY[p.pool_id], ARRAY[1::smallint], ARRAY[1000]) \
     FROM perennial.perennial_queue_permit_pools p WHERE p.kind = 2",
    &[],
);

/// Writes a row whose foreign key is checked at the `COMMIT` and has no target.
static WRITE_A_DEFERRED_VIOLATION: TypedStatement = TypedStatement::new(
    "test_write_a_deferred_violation",
    "INSERT INTO public.deferred_probe (id, other_id) VALUES (1, 2)",
    &[],
);

static SAVEPOINT: SqlScript = SqlScript::new("test_savepoint", "SAVEPOINT test_owed_permits");
static ROLLBACK_TO_SAVEPOINT: SqlScript = SqlScript::new(
    "test_rollback_to_savepoint",
    "ROLLBACK TO SAVEPOINT test_owed_permits",
);

/// The SQL of a body that resets every setting of its session.
static RESET_ALL: SqlScript = SqlScript::new("test_reset_all", "RESET ALL");

/// A harness with two claimed attempts that hold the one stripe of a cluster cap
/// of 8, and their claims.
async fn with_two_claims() -> (GraphTestHarness, ClaimedAttempt, ClaimedAttempt) {
    let h = with_two_due_steps(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    let first = claim_one_attempt(&h).await;
    let second = claim_one_attempt(&h).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));
    (h, first, second)
}

/// A connection of the pool of `h`.
async fn connection_of(h: &GraphTestHarness) -> PooledConnection {
    checkout_batch(&h.pool, &RELEASE_CLAIM, h.pool.caller_work_deadline())
        .await
        .expect("a connection")
}

/// Begins a transaction on `connection` that owes its permit returns.
async fn begin_owing(connection: &mut PooledConnection, deadline: WorkDeadline) -> Transaction<'_> {
    connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin")
}

/// Releases the claim `claimed` of the worker of `h` in `tx`.
async fn release_in(
    tx: &mut Transaction<'_>,
    h: &GraphTestHarness,
    claimed: &ClaimedAttempt,
    deadline: WorkDeadline,
) {
    let release = RELEASE_CLAIM
        .bind()
        .value(&claimed.task_run_id)
        .value(&h.ids.worker_id)
        .value(&claimed.claim_generation)
        .finish();
    let rows = tx.query(&release, deadline).await.expect("the release");
    let outcome: String = rows[0].get("outcome");
    assert_eq!(outcome, "RELEASED");
}

#[tokio::test]
async fn an_owing_transaction_locks_no_stripe_before_its_commit_and_then_returns_every_permit() {
    let (h, first, second) = with_two_claims().await;
    let watcher = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;
    release_in(&mut tx, &h, &second, deadline).await;

    assert_eq!(locked_stripes(&watcher).await, 0, "before the commit");
    tx.commit(deadline).await.expect("commit");

    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

#[tokio::test]
async fn a_rollback_to_a_savepoint_keeps_only_what_was_owed_before_it() {
    let (h, first, second) = with_two_claims().await;
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;
    tx.run_script(&SAVEPOINT, deadline)
        .await
        .expect("the savepoint");
    release_in(&mut tx, &h, &second, deadline).await;
    tx.rollback_to_savepoint(&ROLLBACK_TO_SAVEPOINT, deadline)
        .await
        .expect("the rollback to the savepoint");
    tx.commit(deadline).await.expect("commit");

    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}

/// The next work of the same session returns its permits at once: the setting
/// ended with the transaction.
#[tokio::test]
async fn a_rolled_back_transaction_owes_nothing_and_leaves_no_setting() {
    let (h, first, second) = with_two_claims().await;
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;
    release_in(&mut tx, &h, &second, deadline).await;
    let _rolled_back = tx.rollback(deadline).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));

    let release = RELEASE_CLAIM
        .bind()
        .value(&first.task_run_id)
        .value(&h.ids.worker_id)
        .value(&first.claim_generation)
        .finish();
    let _released = connection
        .query(&release, deadline)
        .await
        .expect("a release in autocommit on the same connection");

    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}

#[tokio::test]
async fn a_second_return_of_the_owed_permits_finds_nothing() {
    let (h, first, _second) = with_two_claims().await;
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;
    let mut answers = Vec::new();
    for _call in 0..2 {
        let rows = tx
            .query(&RETURN_OWED.bind().finish(), deadline)
            .await
            .expect("the return of the owed permits");
        answers.push(rows[0].get::<_, bool>("returned"));
    }
    tx.commit(deadline).await.expect("commit");

    assert_eq!(answers, [true, false]);
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}

#[tokio::test]
async fn a_long_list_of_owed_returns_loses_no_permit() {
    let (h, _first, _second) = with_two_claims().await;
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    let rows = tx
        .query(&RETURN_TWO_IN_MANY_CALLS.bind().finish(), deadline)
        .await
        .expect("the returns");
    assert_eq!(rows[0].get::<_, i64>("calls"), 3_000);
    tx.commit(deadline).await.expect("commit");

    let taken: i64 =
        h.db.client()
            .query_one(
                "SELECT sum(capacity - free)::int8 FROM perennial.perennial_queue_permit_stripes",
                &[],
            )
            .await
            .expect("the permits in use")
            .get(0);
    assert_eq!(taken, 0, "the two permits came back");
    h.teardown().await;
}

/// The entries (pool, stripe, permits) of the list `owed`, in the order of the
/// stripes.
async fn entries_of(h: &GraphTestHarness, owed: &str) -> Vec<(i16, i16, i32)> {
    h.db.client()
        .query(
            "SELECT pool_id, stripe, returned \
             FROM perennial.perennial_owed_permit_returns_of($1) ORDER BY 1, 2",
            &[&owed],
        )
        .await
        .expect("the entries of the list")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

#[tokio::test]
async fn the_list_of_owed_returns_is_read_with_one_sum_for_each_stripe() {
    let h = GraphTestHarness::default_harness().await;
    assert_eq!(
        entries_of(&h, "2:1:1,1:12:2,2:1:4,").await,
        vec![(1, 12, 2), (2, 1, 5)],
        "two entries of one stripe are one"
    );
    let none = entries_of(&h, "").await;
    assert!(none.is_empty(), "an empty list has no entry: {none:?}");
    h.teardown().await;
}

/// The begin, the statements and the commit are the round trips of the
/// transaction: neither the setting nor the return of the permits is one.
#[tokio::test]
async fn an_owing_transaction_sends_a_begin_its_statements_and_a_commit() {
    let (h, first, _second) = with_two_claims().await;
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let names_before = h.pool.sent_by_name().so_far();
    let sent_before = h.pool.statements_sent();
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;
    tx.commit(deadline).await.expect("commit");

    assert_eq!(
        h.pool.sent_by_name().since(&names_before),
        BTreeMap::from([("begin", 1), ("commit", 1), ("test_release_claim", 1)])
    );
    assert_eq!(h.pool.statements_sent() - sent_before, 3);
    h.teardown().await;
}

/// A begin whose deadline had passed opened nothing on the server, so its
/// connection runs the next statement.
#[tokio::test]
async fn an_owing_begin_that_was_not_sent_keeps_its_connection() {
    let h = GraphTestHarness::default_harness().await;
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let pid = backend_pid(&mut connection, deadline).await;
    let passed = WorkDeadline::caller_work(Duration::ZERO);

    match connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, passed)
        .await
    {
        Err(StatementFailure::NotSent { statement, .. }) => assert_eq!(statement, "begin"),
        Err(
            other @ (StatementFailure::StatementRefused { .. }
            | StatementFailure::OutcomeUnknown { .. }),
        ) => panic!("the begin is not sent: {other:?}"),
        Ok(_begun) => panic!("the begin was sent after its deadline"),
    }

    assert_eq!(backend_pid(&mut connection, deadline).await, pid);
    drop(connection);
    h.teardown().await;
}

/// A transaction releases a claim and runs `refused_later`, whose violation the
/// server finds in the commit command. The commit is refused with `sqlstate`,
/// nothing is written, and the connection holds no open transaction.
async fn a_refused_commit_writes_nothing(refused_later: &'static TypedStatement, sqlstate: &str) {
    let (h, first, _second) = with_two_claims().await;
    h.db.client()
        .batch_execute(
            "CREATE TABLE public.deferred_probe ( \
                 id integer PRIMARY KEY, \
                 other_id integer REFERENCES public.deferred_probe (id) \
                     DEFERRABLE INITIALLY DEFERRED)",
        )
        .await
        .expect("the table with a deferred constraint");
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let pid = backend_pid(&mut connection, deadline).await;
    let names_before = h.pool.sent_by_name().so_far();
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;
    let _written = tx
        .execute(&refused_later.bind().finish(), deadline)
        .await
        .expect("the statement whose violation is found later");
    let refused = tx.commit(deadline).await.expect_err("the commit");

    let StatementFailure::StatementRefused { statement, cause } = &refused else {
        panic!("the server refused the commit command: {refused:?}");
    };
    assert_eq!(*statement, "commit");
    assert_eq!(cause.server_error().code().code(), sqlstate);
    assert_eq!(
        h.pool.sent_by_name().since(&names_before),
        BTreeMap::from([
            ("begin", 1),
            ("commit", 1),
            ("rollback", 1),
            ("test_release_claim", 1),
            (refused_later.name(), 1),
        ])
    );
    assert_eq!(
        backend_pid(&mut connection, deadline).await,
        pid,
        "the same connection runs the next statement"
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));
    h.teardown().await;
}

/// The process id of the server session of `connection`.
async fn backend_pid(connection: &mut PooledConnection, deadline: WorkDeadline) -> i32 {
    connection
        .query(&BACKEND_PID.bind().finish(), deadline)
        .await
        .expect("a statement on the connection")[0]
        .get("pid")
}

/// The server refuses the return and skips the `COMMIT`: the failed transaction
/// is open until the rollback.
#[tokio::test]
async fn a_refused_return_of_the_owed_permits_commits_nothing_and_leaves_no_open_transaction() {
    a_refused_commit_writes_nothing(&RETURN_TOO_MANY, "23514").await;
}

#[tokio::test]
async fn a_refused_commit_after_the_return_of_the_owed_permits_takes_the_return_back() {
    a_refused_commit_writes_nothing(&WRITE_A_DEFERRED_VIOLATION, "23503").await;
}

#[tokio::test]
async fn a_commit_that_waits_for_a_stripe_past_its_deadline_commits_nothing() {
    let (h, first, _second) = with_two_claims().await;
    let other = StripeHolder::begin(&h).await;
    other
        .hold(1)
        .await
        .expect("another session holds the stripe");
    let deadline = h.pool.caller_work_deadline();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;

    let cancelled = tx
        .commit(WorkDeadline::caller_work(Duration::from_millis(300)))
        .await
        .expect_err("the commit command is cancelled");

    assert!(
        matches!(
            &cancelled,
            StatementFailure::StatementRefused {
                statement: "commit",
                cause: RefusalCause::CancelledAfterBound { .. },
            }
        ),
        "{cancelled:?}"
    );
    drop(connection);
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));
    h.teardown().await;
}

/// Tests refuse a statement that can return a permit in a transaction with the
/// plain begin, so a writer that lacks the other begin is found by any test
/// that runs it.
#[tokio::test]
async fn a_plain_transaction_refuses_a_statement_that_can_return_a_permit() {
    let (h, first, _second) = with_two_claims().await;
    let pool = Arc::clone(&h.pool);
    let worker_id = h.ids.worker_id;
    let sent = tokio::spawn(async move {
        let deadline = pool.caller_work_deadline();
        let mut connection = checkout_batch(&pool, &RELEASE_CLAIM, deadline)
            .await
            .expect("a connection");
        let mut tx = connection
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let release = RELEASE_CLAIM
            .bind()
            .value(&first.task_run_id)
            .value(&worker_id)
            .value(&first.claim_generation)
            .finish();
        tx.query(&release, deadline).await.map(|rows| rows.len())
    });
    let refused = sent
        .await
        .expect_err("the statement is not sent")
        .into_panic();

    let said = refused
        .downcast_ref::<String>()
        .expect("the text of the refusal");
    assert!(
        said.contains("test_release_claim") && said.contains("begin_owing_permit_returns"),
        "{said}"
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));
    h.teardown().await;
}

/// Runs `writer` while another session holds the one stripe of the cluster cap,
/// and lets go of the stripe when a commit command waits for it. Gives the
/// answer of `writer`.
///
/// A writer that returns a permit in a statement before its commit waits there,
/// and no commit command waits: the test fails then.
async fn waits_for_the_stripe_at_its_commit<T>(
    h: &GraphTestHarness,
    writer: impl Future<Output = T>,
) -> T {
    let watcher = h.db.connect().await;
    let other = StripeHolder::begin(h).await;
    other
        .hold(1)
        .await
        .expect("another session holds the stripe");
    let let_go = other.hold_beside_a_wait_and_end(&watcher, RETURN_AT_THE_COMMIT, 1);
    let (answer, held) = both_end(async { tokio::join!(writer, let_go) }).await;
    held.expect("the other session held the stripe up to its end");
    answer
}

/// The begin items of `claimed`, with the stored facts that a begin needs.
async fn begin_items_of(h: &GraphTestHarness, claimed: &[ClaimedAttempt]) -> Vec<BeginAttemptItem> {
    let keys: Vec<TaskRunInputKey> = claimed.iter().map(TaskRunInputKey::of_claimed).collect();
    let read = read_task_run_inputs(&h.pool, StatementLog::Off, &keys)
        .await
        .expect("the inputs of the attempts");
    claimed
        .iter()
        .map(|attempt| {
            let row = read
                .found
                .get(&attempt.task_run_id)
                .expect("the input of the attempt");
            BeginAttemptItem::from_claimed(attempt, row.deadline_scope)
        })
        .collect()
}

/// The begin of two claims whose lease ended releases both in one transaction.
#[tokio::test]
async fn a_late_begin_returns_the_permits_of_its_claims_at_its_commit() {
    let h = with_two_due_steps(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    let claimed = claim_waiting_attempts(&h, ClaimLimit::from_constant(2)).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));
    let items = begin_items_of(&h, &claimed).await;
    h.advance_clock(PAST_THE_LEASE).await;

    let drain = NoticeDrain::LeaveInOutbox;
    let begin = begin_attempt_batch(&h.pool, StatementLog::Off, h.ids.worker_id, &items, drain);
    let begun = waits_for_the_stripe_at_its_commit(&h, begin)
        .await
        .expect("the begin of the batch");

    for attempt in &claimed {
        let outcome = begun.outcomes.get(&attempt.task_run_id);
        assert!(
            matches!(outcome, Some(BeginAttemptOutcome::LeaseExpired)),
            "{outcome:?}"
        );
    }
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

/// A harness with one cluster stripe of 8 permits, and the run of a graph with
/// an end hook whose two task steps wait to be claimed.
async fn with_two_due_steps_of_a_hooked_graph() -> (GraphTestHarness, Uuid) {
    let hooked = WorkflowSpecConfig::graph(HOOKED).with_run_hook(HookTargetSpec::Task {
        task_name: "t.echo".to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    });
    let config = HarnessConfig::default()
        .with_workflow(hooked)
        .with_cluster_cap(8, 1);
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(HOOKED, 1, |_| Ok(two_steps_side_by_side()));
    let run = h.start_graph(HOOKED, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    (h, run)
}

/// Claims and begins the one due wake-up of `h`.
async fn begin_the_wake_up(h: &GraphTestHarness) -> BegunWakeUp {
    let begun = h.claim_and_begin_wake_up(None).await;
    let Some(BeginWakeUpOutcome::Begun(begun)) = begun else {
        panic!("one wake-up is due and begins: {begun:?}");
    };
    begun
}

/// Runs the graph wake-up `begun`.
async fn graph_wake_up(h: &GraphTestHarness, begun: &BegunWakeUp) -> GraphWakeUpOutcome {
    Box::pin(execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ))
    .await
    .expect("the graph wake-up")
}

/// The end of the run returns the permit of its wake-up and then starts the end
/// hook of the run in the same transaction.
#[tokio::test]
async fn the_end_of_a_graph_run_returns_the_permit_of_its_wake_up_at_its_commit() {
    let (h, _run) = with_two_due_steps_of_a_hooked_graph().await;
    let done = TaskHandlerOutcome::ok_json(&json!({}));
    for _step in 0..2 {
        let step = h.claim_and_begin_one_task().await.expect("a due step");
        h.finish_running_attempt(&step, done.clone(), None).await;
    }
    let begun = begin_the_wake_up(&h).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));

    let ended = waits_for_the_stripe_at_its_commit(&h, graph_wake_up(&h, &begun)).await;

    assert!(
        matches!(ended, GraphWakeUpOutcome::Completed { .. }),
        "{ended:?}"
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    let hook = claim_one_attempt(&h).await;
    assert_eq!(hook.task_name, "t.echo", "the end started its hook");
    h.teardown().await;
}

/// The state of the queue entry of `claimed`.
async fn entry_state_of(h: &GraphTestHarness, claimed: &ClaimedAttempt) -> i16 {
    h.db.client()
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&claimed.task_run_id],
        )
        .await
        .expect("the entry of the attempt")
        .get(0)
}

/// The state of an entry whose begun attempt is asked to stop.
const STOP_REQUESTED: i16 = 5;

/// The drain of a cancelled graph run ends the step that has not begun, and then
/// asks the begun step to stop.
#[tokio::test]
async fn the_drain_of_a_graph_run_returns_the_permit_of_an_ended_step_at_its_commit() {
    let (h, run) = with_two_due_steps_of_a_hooked_graph().await;
    let running = h.claim_and_begin_one_task().await.expect("the begun step");
    let _not_begun = claim_one_attempt(&h).await;
    h.command_applies(run, CANCEL).await;
    let begun = begin_the_wake_up(&h).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 3));

    let _drained = waits_for_the_stripe_at_its_commit(&h, graph_wake_up(&h, &begun)).await;

    assert_eq!(entry_state_of(&h, &running.claimed).await, STOP_REQUESTED);
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}

/// A harness with one cluster stripe of 8 permits and one run of a durable
/// function.
async fn with_a_durable_run() -> (GraphTestHarness, Uuid) {
    let config = HarnessConfig::default()
        .with_workflow(durable_workflow())
        .with_cluster_cap(8, 1);
    let h = GraphTestHarness::new(config).await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    (h, run)
}

/// Runs the wake-up `begun` of a durable function with `body` as its code.
async fn durable_turn<F>(h: &GraphTestHarness, begun: &BegunWakeUp, body: F) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let options = DurableRunOptions::for_test_url(h.db.url());
    Box::pin(run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        begun,
        &options,
        body,
    ))
    .await
    .expect("the durable wake-up")
    .outcome
}

#[tokio::test]
async fn the_end_of_a_durable_run_returns_the_permit_of_its_wake_up_at_its_commit() {
    let (h, _run) = with_a_durable_run().await;
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));

    let turn = durable_turn(&h, &begun, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
    });
    let ended = waits_for_the_stripe_at_its_commit(&h, turn).await;

    assert!(
        matches!(ended, DurableTurnOutcome::Completed { .. }),
        "{ended:?}"
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

/// A turn stops two steps: it ends the one that has not begun, and then asks the
/// begun one to stop.
#[tokio::test]
async fn a_turn_that_stops_its_steps_returns_the_permit_of_an_ended_step_at_its_commit() {
    let (h, _run) = with_a_durable_run().await;
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let turn = durable_turn(&h, &begun, move |ctx| {
        Box::pin(async move {
            let one = DurableTaskRequest::new("t.a", b"1".to_vec());
            let other = DurableTaskRequest::new("t.b", b"1".to_vec());
            let steps = [ctx.start_task(one).await?, ctx.start_task(other).await?];
            started_tx.send(()).expect("the test waits for the steps");
            stop_rx.await.expect("the test lets the turn go on");
            ctx.stop_steps(&steps).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    });
    let stop = async {
        started_rx.await.expect("the two steps are started");
        let running = h.claim_and_begin_one_task().await.expect("the begun step");
        let _not_begun = claim_one_attempt(&h).await;
        assert_eq!(use_of_each_pool(&h).await, each_of(1, 3));
        waits_for_the_stripe_at_its_commit(&h, async {
            stop_tx.send(()).expect("the turn waits");
        })
        .await;
        running
    };
    let (outcome, running) = both_end(async { tokio::join!(turn, stop) }).await;

    assert!(
        matches!(outcome, DurableTurnOutcome::Suspend { .. }),
        "the stop waits for the end of the begun attempt: {outcome:?}"
    );
    assert_eq!(entry_state_of(&h, &running.claimed).await, STOP_REQUESTED);
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}

/// The database step task of the test of a body that resets its session.
const DATABASE_STEP: &str = "db.write";

/// The state of an entry that waits for a claim.
const WAITS_FOR_A_CLAIM: i16 = 1;

/// Lets the write of a step outcome release the claim `claimed` of the worker of
/// `h`. A database step holds no permit, so this is the permit return in the end
/// of the step. A claim that it does not release fails the write.
async fn release_at_the_write_of_a_step_outcome(h: &GraphTestHarness, claimed: &ClaimedAttempt) {
    let ClaimedAttempt {
        task_run_id,
        claim_generation,
        ..
    } = claimed;
    let worker_id = h.ids.worker_id;
    h.db.client()
        .batch_execute(&format!(
            "CREATE FUNCTION public.release_a_claim() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             DECLARE v_outcome text; \
             BEGIN \
             v_outcome := perennial.perennial_release_attempt( \
                 '{task_run_id}'::uuid, {worker_id}, {claim_generation}::bigint); \
             IF v_outcome IS DISTINCT FROM 'RELEASED' THEN \
             RAISE EXCEPTION 'the claim is not released: %', v_outcome; END IF; \
             RETURN NEW; END $f$; \
             CREATE TRIGGER release_a_claim_at_the_outcome \
             BEFORE INSERT ON perennial.perennial_workflow_run_steps \
             FOR EACH ROW WHEN (NEW.state IN (4, 5)) EXECUTE FUNCTION public.release_a_claim()"
        ))
        .await
        .expect("the release at the write of a step outcome");
}

/// The body of a database step that resets every setting of its session. It gives
/// its output only when the reset cleared a setting that a `SET LOCAL` of the same
/// transaction made, as the one of the owed returns is.
async fn resets_every_setting(
    tx: &mut DatabaseStepTx<'_, '_>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    tx.execute_sql("set_a_mark", "SET LOCAL test_step.mark = 'set'", &[], &[])
        .await?;
    tx.execute_sql("reset_all", "RESET ALL", &[], &[]).await?;
    let read = tx
        .query_sql(
            "read_the_mark",
            "SELECT coalesce(current_setting('test_step.mark', true), '')",
            &[],
            &[],
        )
        .await?;
    let mark: String = read.rows.first().expect("one row").get(0);
    match mark.is_empty() {
        true => Ok(b"null".to_vec()),
        false => Err(DatabaseStepBodyError::Unhandled(format!(
            "RESET ALL left the mark {mark:?}"
        ))),
    }
}

/// The `RESET ALL` of the body also clears the setting that makes the returns of
/// the transaction owed. The engine sets it again before it writes the end of the
/// step, so a return in that end waits for the held stripe in the commit command.
#[tokio::test]
async fn a_database_step_whose_body_resets_every_setting_returns_a_permit_at_its_commit() {
    let config = HarnessConfig::default()
        .with_workflow(durable_workflow())
        .with_database_step_task(DATABASE_STEP)
        .with_cluster_cap(8, 1);
    let h = with_two_due_steps(config).await;
    let claimed = claim_one_attempt(&h).await;
    release_at_the_write_of_a_step_outcome(&h, &claimed).await;
    let _run = h.start_graph(DURABLE, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));

    let target = DatabaseStepTarget {
        pool: Arc::clone(&h.pool),
        app_database: AppDatabaseName::parse("main").expect("an app database name"),
        ids: IdClock::Wall,
    };
    let turn = durable_turn(&h, &begun, move |ctx| {
        Box::pin(async move {
            let config = DatabaseStepConfig::default();
            let input = b"1".to_vec();
            let stepped = ctx
                .database_step(&target, DATABASE_STEP, input, config, &[], |mut tx| {
                    Box::pin(async move { resets_every_setting(&mut tx).await })
                })
                .await?;
            assert_eq!(stepped, DurableStepOutcome::Succeeded(b"null".to_vec()));
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    });
    let ended = waits_for_the_stripe_at_its_commit(&h, turn).await;

    assert!(
        matches!(ended, DurableTurnOutcome::Completed { .. }),
        "{ended:?}"
    );
    assert_eq!(entry_state_of(&h, &claimed).await, WAITS_FOR_A_CLAIM);
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

/// A transaction owes a return when the scope of a database step body opens, and the SQL
/// of the body resets every setting, which also clears the list of the owed returns. The
/// script of the scope made the return before that: the stripe is locked before the body,
/// and after the commit the permit is free.
#[tokio::test]
async fn a_return_that_is_owed_before_the_body_of_a_database_step_is_made_before_it() {
    let (h, first, _second) = with_two_claims().await;
    let watcher = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let scripts = scripts_around_a_body();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    release_in(&mut tx, &h, &first, deadline).await;
    assert_eq!(locked_stripes(&watcher).await, 0, "the return is owed");

    tx.run_script(scripts.before, deadline)
        .await
        .expect("the scope of the body");
    assert_eq!(
        locked_stripes(&watcher).await,
        1,
        "the return is made before the body"
    );
    tx.run_script(&RESET_ALL, deadline)
        .await
        .expect("the reset of the body");
    run_script_after_a_body(&mut tx, deadline)
        .await
        .expect("the session of the engine");
    tx.commit(deadline).await.expect("commit");

    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}

/// A late cancel can end a statement of the failed end of a database step. The engine then
/// goes back to the savepoint of the body and sends the script after the body again. What the
/// first try of the end released goes back with the savepoint, and so does the return that
/// it owed: the second try releases the claim again, and the commit returns the permit once.
#[tokio::test]
async fn a_return_that_the_first_try_of_an_end_owed_goes_back_with_the_savepoint_of_the_body() {
    let (h, first, _second) = with_two_claims().await;
    let watcher = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let scripts = scripts_around_a_body();
    let mut connection = connection_of(&h).await;
    let mut tx = begin_owing(&mut connection, deadline).await;
    tx.run_script(scripts.before, deadline)
        .await
        .expect("the scope of the body");

    // The first try of the end: the session of the engine, then a release that owes a return.
    run_script_after_a_body(&mut tx, deadline)
        .await
        .expect("the session of the engine");
    release_in(&mut tx, &h, &first, deadline).await;
    assert_eq!(locked_stripes(&watcher).await, 0, "the return is owed");

    // The late cancel: back to the savepoint, and the session of the engine again.
    tx.rollback_to_savepoint(scripts.back_to_the_savepoint, deadline)
        .await
        .expect("the way back to the savepoint");
    run_script_after_a_body(&mut tx, deadline)
        .await
        .expect("the session of the engine, again");
    let owed = tx
        .query(&RETURN_OWED.bind().finish(), deadline)
        .await
        .expect("the return of the owed permits");
    assert!(
        !owed[0].get::<_, bool>("returned"),
        "the return of the first try went back with the savepoint"
    );

    // The second try of the end: the release is new, so the first one went back too.
    release_in(&mut tx, &h, &first, deadline).await;
    assert_eq!(
        locked_stripes(&watcher).await,
        0,
        "the return is owed again"
    );
    tx.commit(deadline).await.expect("commit");

    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}

/// Starts two task steps and waits for the first one.
fn starts_two_steps_and_waits(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let one = DurableTaskRequest::new("t.a", b"1".to_vec());
        let other = DurableTaskRequest::new("t.b", b"1".to_vec());
        let first = ctx.start_task(one).await?;
        let _second = ctx.start_task(other).await?;
        let _ended = ctx.await_step(first)?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

#[tokio::test]
async fn the_drain_of_a_durable_run_returns_the_permit_of_an_ended_step_at_its_commit() {
    let (h, run) = with_a_durable_run().await;
    let started = h.durable_turn_of(DURABLE, starts_two_steps_and_waits).await;
    assert!(
        matches!(started.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        started.outcome
    );
    let running = h.claim_and_begin_one_task().await.expect("the begun step");
    let _not_begun = claim_one_attempt(&h).await;
    h.command_applies(run, CANCEL).await;
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 3));

    let turn = durable_turn(&h, &begun, starts_two_steps_and_waits);
    let drained = waits_for_the_stripe_at_its_commit(&h, turn).await;

    assert!(
        matches!(
            drained,
            DurableTurnOutcome::Ending {
                open_steps_remaining: 1,
                ..
            }
        ),
        "{drained:?}"
    );
    assert_eq!(entry_state_of(&h, &running.claimed).await, STOP_REQUESTED);
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));
    h.teardown().await;
}
