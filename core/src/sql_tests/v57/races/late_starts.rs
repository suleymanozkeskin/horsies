//! Races of a start in one statement with its own repeat. The client lost the connection
//! of the first copy, so the first copy can still run, or start later, when the repeat is
//! refused. The refusal must not say that nothing is written while that is so.
//!
//! A copy that runs holds the root start lock, and a refused repeat waits for it. A copy
//! that did not start yet holds nothing: the call lock (`LOCK_NS_CALL`) and the age of
//! its id decide then, as for a send ([`super::late_sends`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_model::core::defaults::{
    LOCK_NS_CALL, LOCK_NS_ID_RANGE, LOCK_NS_ROOT_START_ID, MAX_CLIENT_CLOCK_SKEW_SECS,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::repeat::{
    repeat_workflow_start, RepeatOutcome, RepeatStartError, UnsettledFirstCopy,
};
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_in_one_statement, start_workflow, ClassCompare, NotWritten, OneStatementStart,
    StartLineage, StartMode, StartWorkflowAnswer, StartWorkflowError,
};

const LOG: StatementLog = StatementLog::Off;
const DRAIN: NoticeDrain<'static> = NoticeDrain::LeaveInOutbox;

/// The workflow that the tests start: a graph of the default harness.
const WORKFLOW: &str = "wf.main";

/// A priority that no other start of a test uses, so its pair with the route is new.
const PRIORITY: i16 = 37;

/// The seconds that take the clock of the database past the last moment at which the
/// statement of a call writes: one more than [`MAX_CLIENT_CLOCK_SKEW_SECS`].
const PAST_THE_LAST_START: i64 = MAX_CLIENT_CLOCK_SKEW_SECS + 1;

/// The pair of the wake-up route of [`WORKFLOW`] and [`PRIORITY`], which the first start
/// with that priority writes. A session that holds it uncommitted keeps the start behind
/// its locks and before its commit.
fn hold_the_route_pair() -> String {
    format!(
        "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT r.route_id, {PRIORITY} \
         FROM perennial.perennial_workflows w \
         JOIN perennial.perennial_workflow_versions wv \
           ON wv.workflow_id = w.workflow_id AND wv.version = 1 \
         JOIN perennial.perennial_claim_routes r \
           ON r.kind = 2 AND r.workflow_version_id = wv.workflow_version_id \
          AND r.execution_mode = wv.execution_mode \
         WHERE w.name = '{WORKFLOW}'"
    )
}

/// The workflow `from` is called `to` in the registry. A workflow with another name is
/// not registered, so a repeat of its start is refused.
fn renamed(from: &str, to: &str) -> String {
    format!(
        "SET session_replication_role = replica; \
         UPDATE perennial.perennial_workflows SET name = '{to}' WHERE name = '{from}'; \
         RESET session_replication_role"
    )
}

/// A harness with the test clock, whose pool knows the retention class from a start of
/// the transaction: the one statement is not asked before that.
async fn warm_harness() -> GraphTestHarness {
    let h = GraphTestHarness::new(HarnessConfig::default()).await;
    h.install_test_clock().await;
    let item = WorkflowStartItem::new(WORKFLOW, Some(1), h.workflow_class_id, b"0".to_vec());
    let start =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start");
    let _started = start_workflow(&h.pool, LOG, DRAIN, &start, StartMode::Fresh)
        .await
        .expect("the first start of the pool");
    h
}

/// The present time of the clock of the database.
async fn db_now(observer: &Client) -> DateTime<Utc> {
    observer
        .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
        .await
        .expect("the clock of the database")
        .get(0)
}

/// A start of one run with an id of the present clock of the database.
async fn call_of_one(h: &GraphTestHarness, observer: &Client) -> PreparedWorkflowStart {
    let now = db_now(observer).await;
    let mut item = WorkflowStartItem::new(WORKFLOW, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(mint_task_id_at(now.timestamp_millis()).expect("an id"));
    item.priority_override = Some(PRIORITY);
    prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a valid start")
}

async fn first_copy(h: &GraphTestHarness, start: &PreparedWorkflowStart) -> OneStatementStart {
    let (caller, compare) = (StartLineage::Caller, ClassCompare::NotCompared);
    start_in_one_statement(&h.pool, LOG, DRAIN, start, caller, compare)
        .await
        .expect("the statement answers")
}

async fn repeated(
    h: &GraphTestHarness,
    start: &PreparedWorkflowStart,
) -> Result<RepeatOutcome<StartWorkflowAnswer>, RepeatStartError> {
    repeat_workflow_start(&h.pool, LOG, DRAIN, start).await
}

async fn is_written(observer: &Client, run: Uuid) -> bool {
    let runs = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1";
    count(observer, runs, &[&run]).await == 1
}

/// How many advisory locks of the class `class` the backend `pid` holds.
async fn advisory_locks_of(observer: &Client, pid: i32, class: i32) -> i64 {
    let locks = "SELECT count(*) FROM pg_locks l \
                 WHERE l.pid = $1 AND l.locktype = 'advisory' \
                   AND l.classid::bigint = $2 AND l.objsubid = 2 AND l.granted";
    count(observer, locks, &[&pid, &i64::from(class)]).await
}

/// The first copy waits behind a row while the start of its repeat is refused. The repeat
/// waits for the copy, which holds the root start lock, and answers with its run.
#[tokio::test]
async fn a_refused_repeat_of_a_start_waits_for_the_first_copy_that_runs() {
    let h = warm_harness().await;
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let holder = Holder::connect(h.db.url()).await;
    let start = call_of_one(&h, &observer).await;
    holder.begin().await;
    holder.batch(&hold_the_route_pair()).await;
    // In a box: the await of the copy ends its borrow of the harness before the teardown.
    let mut first = Box::pin(first_copy(&h, &start));
    let first_backend = tokio::select! {
        biased;
        answer = &mut first => panic!("the first copy waits for the row: {answer:?}"),
        blocked = wait_until_blocked_by(&observer, holder.pid(), LockWait::AnyLock) => blocked,
    };
    observer
        .batch_execute(&renamed(WORKFLOW, "gone"))
        .await
        .expect("the workflow leaves the registry");

    let mut repeat = Box::pin(repeated(&h, &start));
    tokio::select! {
        biased;
        answer = &mut repeat => panic!("the repeat waits for the first copy: {answer:?}"),
        _blocked = wait_until_blocked_by(&observer, first_backend, LockWait::Advisory) => {}
    }
    assert!(
        !is_written(&observer, start.workflow_run_id).await,
        "nothing is committed"
    );

    holder.rollback().await;
    let answer = first.await;
    assert!(
        matches!(answer, OneStatementStart::Started(_)),
        "{answer:?}"
    );
    let found = repeat.await.expect("the run answers");
    assert!(
        matches!(
            found,
            RepeatOutcome::Repaired {
                first_call_committed: true,
                ..
            }
        ),
        "{found:?}"
    );
    h.teardown().await;
}

/// The first copy did not start yet. It can until its id is too old; after that it writes
/// nothing, and the refusal of a repeat is final.
#[tokio::test]
async fn a_refusal_of_a_start_is_final_only_when_the_first_copy_is_too_old_to_start() {
    let h = warm_harness().await;
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let start = call_of_one(&h, &observer).await;
    let called_at = db_now(&observer).await;
    observer
        .batch_execute(&renamed(WORKFLOW, "gone"))
        .await
        .expect("the workflow leaves the registry");

    let first = match repeated(&h, &start).await {
        Err(RepeatStartError::RefusedWhileFirstCanCommit { first, .. }) => first,
        other => panic!("the first copy can still commit: {other:?}"),
    };
    let UnsettledFirstCopy::MayArrive { final_from } = first else {
        panic!("no copy runs: {first:?}");
    };
    let window = chrono::Duration::seconds(MAX_CLIENT_CLOCK_SKEW_SECS);
    assert!(
        (final_from - (called_at + window)).abs() < chrono::Duration::seconds(5),
        "{final_from}"
    );

    h.advance_clock(PAST_THE_LAST_START).await;
    let end = repeated(&h, &start).await;
    assert!(
        matches!(
            end,
            Err(RepeatStartError::Start(
                StartWorkflowError::WorkflowVersionNotRegistered { .. }
            ))
        ),
        "{end:?}"
    );
    observer
        .batch_execute(&renamed("gone", WORKFLOW))
        .await
        .expect("the workflow comes back");
    let late = first_copy(&h, &start).await;
    assert_eq!(
        late,
        OneStatementStart::NotWritten(NotWritten::AtTheServer),
        "the statement ran, and the age of the id stopped it"
    );
    let fresh = call_of_one(&h, &observer).await;
    let control = first_copy(&h, &fresh).await;
    assert!(
        matches!(control, OneStatementStart::Started(_)),
        "the same start with a young id: {control:?}"
    );
    assert!(!is_written(&observer, start.workflow_run_id).await);
    h.teardown().await;
}

/// A start that names no version takes the transaction, which needs a `COMMIT` of its
/// client: no copy of it commits after its client gave up. So the refusal of its repeat
/// is final at once, also while its id is young.
#[tokio::test]
async fn a_refusal_of_a_start_that_took_the_transaction_is_final_at_once() {
    let h = warm_harness().await;
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let now = db_now(&observer).await;
    let mut item = WorkflowStartItem::new(WORKFLOW, None, h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(mint_task_id_at(now.timestamp_millis()).expect("an id"));
    let start = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    observer
        .batch_execute(&renamed(WORKFLOW, "gone"))
        .await
        .expect("the workflow leaves the registry");

    let end = repeated(&h, &start).await;

    assert!(
        matches!(
            end,
            Err(RepeatStartError::Start(
                StartWorkflowError::WorkflowVersionNotRegistered { .. }
            ))
        ),
        "{end:?}"
    );
    h.teardown().await;
}

/// A repeat that holds the call lock of a start keeps the statement of the start from
/// writing: the statement tries the lock and does not wait for it.
#[tokio::test]
async fn the_statement_of_a_start_writes_nothing_while_another_copy_holds_the_call_lock() {
    let h = warm_harness().await;
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let holder = Holder::connect(h.db.url()).await;
    let start = call_of_one(&h, &observer).await;
    holder.begin().await;
    let _locked = holder
        .query(
            "SELECT pg_advisory_xact_lock($1, hashtext($2::uuid::text))",
            &[&LOCK_NS_CALL, &start.workflow_run_id],
        )
        .await;

    let beside = first_copy(&h, &start).await;

    assert_eq!(
        beside,
        OneStatementStart::NotWritten(NotWritten::AtTheServer)
    );
    assert!(!is_written(&observer, start.workflow_run_id).await);
    holder.rollback().await;
    let alone = first_copy(&h, &start).await;
    assert!(matches!(alone, OneStatementStart::Started(_)), "{alone:?}");
    h.teardown().await;
}

/// The statement takes the call lock, then the root start lock, then the id range: while
/// it waits for the root start lock, it holds the call lock and no lock of an id range.
#[tokio::test]
async fn the_statement_of_a_start_takes_the_call_lock_then_the_root_start_lock_then_the_id_range() {
    let h = warm_harness().await;
    let observer = perennial_core_store::test_support::connect(h.db.url()).await;
    let holder = Holder::connect(h.db.url()).await;
    let start = call_of_one(&h, &observer).await;
    holder.begin().await;
    let _locked = holder
        .query(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2::uuid))",
            &[&LOCK_NS_ROOT_START_ID, &start.workflow_run_id],
        )
        .await;
    // In a box: the await of the copy ends its borrow of the harness before the teardown.
    let mut first = Box::pin(first_copy(&h, &start));
    let waiting = tokio::select! {
        biased;
        answer = &mut first => panic!("the start waits for the root start lock: {answer:?}"),
        blocked = wait_until_blocked_by(&observer, holder.pid(), LockWait::Advisory) => blocked,
    };

    assert_eq!(advisory_locks_of(&observer, waiting, LOCK_NS_CALL).await, 1);
    assert_eq!(
        advisory_locks_of(&observer, waiting, LOCK_NS_ID_RANGE).await,
        0
    );

    holder.rollback().await;
    let answer = first.await;
    assert!(
        matches!(answer, OneStatementStart::Started(_)),
        "{answer:?}"
    );
    h.teardown().await;
}
