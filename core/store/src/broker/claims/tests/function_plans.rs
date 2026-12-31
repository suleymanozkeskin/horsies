//! The functions of the database that work on a batch of attempts do work in proportion
//! to it. The plans of the statements inside a function come from `auto_explain`, with
//! the rows of one real call, under the settings of the kept sessions of the core.

use std::sync::PoisonError;

use serde_json::Value;

use super::batch_plans::{array_text, claimed_batch, rows_refused_by_joins, BATCH};
use super::*;
use crate::test_support::connect_collecting_notices;
use crate::test_support::queue_plans::PLANNERS;
use perennial_core_db::db::KEPT_SESSION_SETUP_SQL;
use perennial_core_model::catalog::{AttemptEndedBy, SeatEndCode};

/// `auto_explain` sends the plan of each statement, also inside a function, as a notice.
const SEND_EACH_PLAN: &str = "LOAD 'auto_explain'; SET auto_explain.log_min_duration = 0; \
     SET auto_explain.log_analyze = on; SET auto_explain.log_timing = off; \
     SET auto_explain.log_nested_statements = on; SET auto_explain.log_format = json; \
     SET auto_explain.log_level = notice; SET client_min_messages = notice";

/// The tables that the functions read, analysed while they are empty.
const READ_WHILE_EMPTY: &str = "ANALYZE perennial.perennial_attempt_queue; \
     ANALYZE perennial.perennial_idempotency_keys; ANALYZE perennial.perennial_run_change_waiters; \
     ANALYZE perennial.perennial_run_change_notices; ANALYZE perennial.perennial_queue_permit_pools; \
     ANALYZE perennial.perennial_queue_permit_stripes";

/// Each entry has an open key (its own id), a run that waits for its end, and a place in a
/// limit of its queue and of the cluster.
const KEYS_WAITERS_AND_PLACES: &str = "SET session_replication_role = replica; \
     INSERT INTO perennial.perennial_idempotency_keys \
         (key_digest, subject_id, request_digest, keep, subject_kind, state) \
     SELECT q.task_run_id, q.task_run_id, q.task_run_id, interval '1 day', 1, 1 \
     FROM perennial.perennial_attempt_queue q; \
     INSERT INTO perennial.perennial_run_change_waiters \
         (target_id, waiter_run_id, waiter_step_seq, value_name_id, \
          waiter_retention_class_id, target_kind, fact_kind) \
     SELECT q.task_run_id, gen_random_uuid(), 1, 0, 1, 1, 1 \
     FROM perennial.perennial_attempt_queue q; \
     INSERT INTO perennial.perennial_queue_permit_pools \
         (pool_id, permit_limit, queue_id, kind, stripe_count) \
     SELECT 9001, 1000, r.queue_id, 1, 1 FROM perennial.perennial_claim_routes r \
     WHERE r.route_id = (SELECT min(q.route_id) FROM perennial.perennial_attempt_queue q); \
     INSERT INTO perennial.perennial_queue_permit_pools \
         (pool_id, permit_limit, queue_id, kind, stripe_count) VALUES (9002, 1000, NULL, 2, 1); \
     INSERT INTO perennial.perennial_queue_permit_stripes (pool_id, stripe, capacity, free) \
     VALUES (9001, 0, 1000, 500), (9002, 0, 1000, 500); \
     UPDATE perennial.perennial_attempt_queue SET queue_stripe = 0, cluster_stripe = 0; \
     RESET session_replication_role";

/// The statements in the notices of `auto_explain` whose joins refused more rows than the
/// batch has members: the start of the text, and the count.
fn quadratic_statements(notices: &[String]) -> Vec<String> {
    notices
        .iter()
        .filter_map(|notice| notice.split_once("plan:\n"))
        .filter_map(|(_, plan)| {
            let explained: Value = serde_json::from_str(plan).expect("the plan is JSON");
            let refused = rows_refused_by_joins(&explained["Plan"]);
            let text = explained["Query Text"].as_str().unwrap_or("no text");
            (refused > BATCH as f64).then(|| {
                let start: String = text.chars().take(160).collect();
                format!("{refused} rows refused by joins: {start}")
            })
        })
        .collect()
}

/// Renews the leases of a claimed batch, begins it and ends it as completed, after
/// `statistics` on the empty tables. Each call has an effect on every member.
async fn assert_functions_are_linear(statistics: &str, planner: &str) {
    let fx = TaskSendFixture::new().await;
    let (client, notices) = connect_collecting_notices(fx.pool.url()).await;
    client.batch_execute(statistics).await.expect("statistics");
    let claimed = claimed_batch(&fx).await;
    client
        .batch_execute(KEYS_WAITERS_AND_PLACES)
        .await
        .expect("the keys, the waiters and the places");
    client
        .batch_execute(&format!(
            "{KEPT_SESSION_SETUP_SQL}; {planner}; {SEND_EACH_PLAN}"
        ))
        .await
        .expect("the settings of the session");

    let worker = fx.ids.worker_id;
    let ids = array_text(claimed.iter().map(|c| c.task_run_id.to_string()), "uuid");
    let generations = array_text(
        claimed.iter().map(|c| c.claim_generation.to_string()),
        "bigint",
    );
    let renewed: i32 = client
        .query_one(
            &format!(
                "SELECT perennial.perennial_renew_attempt_leases( \
                     {worker}, {ids}, {generations}, interval '10 minutes')"
            ),
            &[],
        )
        .await
        .expect("renew the leases")
        .get(0);
    assert_eq!(usize::try_from(renewed), Ok(BATCH));

    let items: Vec<BeginAttemptItem> = claimed
        .iter()
        .map(|claimed| BeginAttemptItem::from_claimed(claimed, None))
        .collect();
    let begun = begin_attempt_batch(
        &fx.core,
        StatementLog::Off,
        worker,
        &items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin the batch");
    assert!(begun
        .outcomes
        .values()
        .all(|outcome| matches!(outcome, BeginAttemptOutcome::Begun { .. })));

    let class = claimed[0].retention_class_id;
    let same =
        |value: String, element: &str| format!("array_fill({value}::{element}, ARRAY[{BATCH}])");
    let ended: i64 = client
        .query_one(
            &format!(
                "SELECT count(*) FILTER (WHERE e.write_status = 'APPLIED') \
                 FROM perennial.perennial_end_task_run_batch( \
                     p_task_run_ids => {ids}, p_retention_class_ids => {classes}, \
                     p_ended_bys => {ended_bys}, p_outcomes => {outcomes}, \
                     p_worker_ids => {workers}, p_claim_generations => {generations}, \
                     p_attempts => {attempts}, p_ended_hows => {ended_hows}, \
                     p_key_digests => {ids}) e",
                classes = same(class.to_string(), "smallint"),
                ended_bys = same(AttemptEndedBy::Worker.to_db_code().to_string(), "smallint"),
                outcomes = same("1".to_owned(), "smallint"),
                workers = same(worker.to_string(), "integer"),
                attempts = same("1".to_owned(), "smallint"),
                ended_hows = same(SeatEndCode::BodyEnded.to_db_code().to_string(), "smallint"),
            ),
            &[],
        )
        .await
        .expect("end the batch")
        .get(0);
    assert_eq!(usize::try_from(ended), Ok(BATCH));

    let sent = std::mem::take(&mut *notices.lock().unwrap_or_else(PoisonError::into_inner));
    let quadratic = quadratic_statements(&sent);
    assert!(
        quadratic.is_empty(),
        "{statistics:?}, {planner}: {quadratic:#?}"
    );
    assert!(
        sent.iter()
            .any(|notice| notice.contains("DELETE FROM perennial_attempt_queue")),
        "auto_explain sent no plan from inside the end function"
    );
    let effects = client
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_idempotency_keys WHERE state = 2), \
                    (SELECT count(*) FROM perennial.perennial_run_change_notices), \
                    (SELECT sum(free) FROM perennial.perennial_queue_permit_stripes \
                     WHERE pool_id IN (9001, 9002))",
            &[],
        )
        .await
        .expect("the effects of the end");
    let batch = i64::try_from(BATCH).expect("a small batch");
    assert_eq!(
        (
            effects.get::<_, i64>(0),
            effects.get::<_, i64>(1),
            effects.get::<_, i64>(2)
        ),
        (batch, batch, 1000 + 2 * batch),
        "every key ended, every waiter has a notice, every place is free again"
    );
}

#[tokio::test]
async fn the_functions_of_a_batch_are_linear_on_tables_that_were_never_analysed() {
    assert_functions_are_linear("SELECT 1", PLANNERS[0]).await;
}

#[tokio::test]
async fn the_functions_of_a_batch_are_linear_with_statistics_of_empty_tables() {
    assert_functions_are_linear(READ_WHILE_EMPTY, PLANNERS[0]).await;
}

#[tokio::test]
async fn the_functions_of_a_batch_are_linear_with_nested_loops_alone() {
    assert_functions_are_linear("SELECT 1", PLANNERS[1]).await;
}
