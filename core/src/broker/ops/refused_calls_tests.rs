//! The counts of the refused held calls: the pure count, the read of stored
//! rows, and the index that serves it.

use chrono::TimeDelta;

use super::*;
use crate::broker::outbox::{encode_refused_answer, CallRefusedAtApply};
use crate::history::identity::uuid7::mint_workflow_id;
use crate::test_support::connect;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::events::HeldCallReasonNotice;

const LIMIT_FULL: HeldCallRefusalNotice = HeldCallRefusalNotice::Reason {
    code: HeldCallReasonNotice::RunLimitFull,
};
const NOT_REGISTERED: HeldCallRefusalNotice = HeldCallRefusalNotice::Deploy {
    code: DeployCode::TaskNotRegistered,
};

/// A refused call `minutes` before the read.
fn refused(refusal: HeldCallRefusalNotice, minutes: i64) -> RefusedRow {
    let read_at = DateTime::<Utc>::UNIX_EPOCH + TimeDelta::days(20_000);
    RefusedRow {
        refusal,
        applied_at: read_at - TimeDelta::minutes(minutes),
        read_at,
    }
}

fn count(refusal: HeldCallRefusalNotice, calls: u64) -> RefusedCallCount {
    RefusedCallCount { refusal, calls }
}

#[test]
fn no_refused_call_gives_no_code_and_the_whole_window() {
    let report = counted(&[], 10);
    assert_eq!(report.window, REFUSED_CALLS_WINDOW);
    assert_eq!(report.by_code, Vec::new());
}

#[test]
fn each_code_has_its_own_count_and_the_most_frequent_code_stands_first() {
    let rows = [
        refused(NOT_REGISTERED, 1),
        refused(LIMIT_FULL, 2),
        refused(LIMIT_FULL, 3),
    ];
    let report = counted(&rows, 10);
    assert_eq!(report.window, REFUSED_CALLS_WINDOW);
    assert_eq!(
        report.by_code,
        [count(LIMIT_FULL, 2), count(NOT_REGISTERED, 1)]
    );
}

#[test]
fn a_read_that_met_its_bound_names_the_shorter_window_that_it_covers() {
    let rows = [refused(LIMIT_FULL, 5), refused(LIMIT_FULL, 30)];
    let report = counted(&rows, 2);
    assert_eq!(report.window, Duration::from_secs(30 * 60));
    assert_eq!(report.by_code, [count(LIMIT_FULL, 2)]);
}

/// Stores a refused call that was applied `age` ago (a PostgreSQL interval).
async fn store_refused(fixture: &TaskSendFixture, refusal: &CallRefusedAtApply, age: &str) {
    let (code, detail) = encode_refused_answer(refusal).expect("a refusal has a stored form");
    let command_id = mint_workflow_id().expect("a command id");
    let client = connect(fixture.pool.url()).await;
    let written = client
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
             (command_id, queued_at, applied_at, kind, state, answer, answer_detail) \
             SELECT $1, t.at, t.at, 3, 2, $2, $3 \
             FROM (SELECT perennial.perennial_now() - $4::text::interval AS at) t",
            &[&command_id, &code.to_db_code(), &detail, &age],
        )
        .await
        .expect("store a refused call");
    assert_eq!(written, 1);
}

#[tokio::test]
async fn the_read_counts_the_stored_refusals_of_the_window_and_no_older_one() {
    let fixture = TaskSendFixture::new().await;
    let not_registered = CallRefusedAtApply::DeployRefused {
        item_index: 0,
        code: DeployCode::TaskNotRegistered,
    };
    store_refused(&fixture, &not_registered, "1 minute").await;
    store_refused(&fixture, &not_registered, "23 hours").await;
    store_refused(&fixture, &CallRefusedAtApply::PayloadMalformed, "25 hours").await;

    let report = read_refused_calls(&fixture.core, StatementLog::Off)
        .await
        .expect("read the refused calls");

    assert_eq!(report.window, REFUSED_CALLS_WINDOW);
    assert_eq!(report.by_code, [count(NOT_REGISTERED, 2)]);
}

/// The planner can serve the read from the index of the refused calls, so it
/// passes no applied call. The generic plan is the one of a prepared statement.
#[tokio::test]
async fn the_index_of_the_refused_calls_serves_the_read() {
    let fixture = TaskSendFixture::new().await;
    let client = connect(fixture.pool.url()).await;
    client
        .batch_execute("SET enable_seqscan = off; SET plan_cache_mode = force_generic_plan")
        .await
        .expect("set the planner");
    let sql = READ_REFUSED_CALLS.sql();
    client
        .batch_execute(&format!("PREPARE refused (bigint, bigint) AS {sql}"))
        .await
        .expect("prepare the read");
    let rows = client
        .query("EXPLAIN EXECUTE refused (86400, 10000)", &[])
        .await
        .expect("explain the read");
    let plan: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    let plan = plan.join("\n");
    assert!(plan.contains("perennial_caller_commands_refused"), "{plan}");
    assert!(!plan.contains("Seq Scan"), "{plan}");
    assert!(!plan.contains("Sort"), "{plan}");
}
