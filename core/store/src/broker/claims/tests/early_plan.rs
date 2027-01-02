//! A claim whose plan was made while the queue was almost empty, on a queue that
//! has grown since. No `ANALYZE` ran between the two, so the session still runs
//! the plan of the small table.

use std::time::Instant;

use super::*;
use crate::broker::core_rows::{checkout_batch, query_on};
use crate::test_support::registries::registration_of;
use perennial_core_db::db::{CorePool, TypedStatement};
use perennial_core_db::db_test_support::errors::test_deadline;

/// The routes of the claim beside the route of the first task.
const MORE_ROUTES: i32 = 39;
/// The due attempts of the grown queue.
const DUE_ATTEMPTS: i64 = 20_000;
/// The measured claims on the grown queue.
const CLAIMS: usize = 9;

/// Makes a session report its table statistics before it answers this statement.
static REPORT_STATISTICS: TypedStatement = TypedStatement::new(
    "test_report_statistics",
    "SELECT 1 FROM pg_stat_force_next_flush()",
    &[],
);

/// The routes and priorities of a wide claim. The rows name queues that do not
/// exist, so the session switches the foreign keys off. A queue without a permit
/// pool is a queue without a cap.
fn more_routes_sql() -> String {
    format!(
        "SET session_replication_role = replica; \
         DELETE FROM perennial.perennial_queue_permit_stripes; \
         DELETE FROM perennial.perennial_queue_permit_pools; \
         INSERT INTO perennial.perennial_claim_routes (route_id, queue_id, kind, execution_mode) \
         SELECT 9000 + g, 1000 + g, 1, 1 FROM generate_series(1, {MORE_ROUTES}) g; \
         INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         SELECT 9000 + g, 50 FROM generate_series(1, {MORE_ROUTES}) g; \
         ALTER TABLE perennial.perennial_attempt_queue SET (autovacuum_enabled = off); \
         ANALYZE perennial.perennial_attempt_queue; \
         ANALYZE perennial.perennial_route_priorities; \
         ANALYZE perennial.perennial_claim_routes;"
    )
}

/// The due attempts of the grown queue, one minute due, spread over the routes.
fn due_attempts_sql() -> String {
    format!(
        "INSERT INTO perennial.perennial_attempt_queue \
             (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
              origin, suspect_count, retention_class_id) \
         SELECT gen_random_uuid(), now() - interval '1 minute', 9001 + g % {MORE_ROUTES}, \
                q.task_name_id, 50, 1, 1, 0, 1, 0, q.retention_class_id \
         FROM (SELECT * FROM perennial.perennial_attempt_queue LIMIT 1) q, \
              generate_series(1, {DUE_ATTEMPTS}) g"
    )
}

async fn report_statistics_of(pool: &CorePool) {
    let deadline = test_deadline();
    let mut connection = checkout_batch(pool, &REPORT_STATISTICS, deadline)
        .await
        .expect("the only connection");
    let statement = REPORT_STATISTICS.bind().finish();
    let _rows = query_on(&mut connection, StatementLog::Off, &statement, deadline)
        .await
        .expect("report the statistics");
}

/// The rows of the attempt queue that whole-table reads returned so far.
async fn rows_of_whole_table_reads(client: &tokio_postgres::Client) -> i64 {
    client
        .batch_execute("SELECT pg_stat_force_next_flush()")
        .await
        .expect("report the statistics of the test session");
    client
        .query_one(
            "SELECT seq_tup_read FROM pg_stat_user_tables \
             WHERE schemaname = 'perennial' AND relname = 'perennial_attempt_queue'",
            &[],
        )
        .await
        .expect("the statistics of the attempt queue")
        .get(0)
}

/// Prints the median time of a claim, for the comparison of server versions.
#[tokio::test]
async fn a_plan_made_on_an_empty_queue_does_not_read_the_grown_queue_whole() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    // One connection: every claim runs the plan that the first claim made.
    let session = session_core_pool_for_test_url(fx.pool.url(), 1);
    let queue_id = fx.ids.queues["default"];
    let first_route = route_id_for(&client, queue_id, 1).await;
    let _first = send_plain(&fx, "plain_task", b"1").await;
    client
        .batch_execute(&more_routes_sql())
        .await
        .expect("the routes of the claim");
    let request = ClaimAttemptsRequest {
        registration: registration_of(&session, fx.ids.worker_id).await,
        routes: std::iter::once(first_route)
            .chain(9001..=9000 + MORE_ROUTES)
            .map(|route_id| ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            })
            .collect(),
        limit: ClaimLimit::from_constant(1),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let claim = || claim_attempts(&session, StatementLog::Off, &request);
    let early = claim().await.expect("the claim that makes the plan");
    assert_eq!(early.claimed.len(), 1, "the first task is due");

    client
        .batch_execute(&due_attempts_sql())
        .await
        .expect("the due attempts");
    report_statistics_of(&session).await;
    let before = rows_of_whole_table_reads(&client).await;
    let mut times = Vec::with_capacity(CLAIMS);
    for _ in 0..CLAIMS {
        let began = Instant::now();
        let answer = claim().await.expect("a claim on the grown queue");
        times.push(began.elapsed());
        assert_eq!(answer.claimed.len(), 1, "a due attempt is claimed");
    }
    report_statistics_of(&session).await;
    let read_whole = rows_of_whole_table_reads(&client).await - before;

    times.sort();
    println!(
        "claim with an early plan: {DUE_ATTEMPTS} due, median {:?}, longest {:?}, \
         {read_whole} rows by whole-table reads",
        times[CLAIMS / 2],
        times[CLAIMS - 1]
    );
    assert_eq!(read_whole, 0, "no claim reads the whole queue");
}
