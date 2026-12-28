//! The due work of the cluster: what waits for a seat, what for a cap, and that
//! the count reads only its indexes.

use super::due_work::{read_due_work, DueWorkNow, READ_DUE_WORK};
use crate::broker::core_rows::StatementLog;
use crate::test_support::queue_plans::{fill_attempt_queue, plan_in_a_core_session, reads_index};
use crate::test_support::task_send_fixture::TaskSendFixture;

const DUE_ENTRIES: &str = "INSERT INTO perennial.perennial_attempt_queue \
        (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, \
         suspect_count, retention_class_id) \
     SELECT gen_random_uuid(), now() - interval '1 minute', r, 1, 50, 1, 1, 0, 1, 0, 1 \
     FROM (VALUES (9101, 25), (9102, 7), (9103, 9), (9104, 5)) v(r, n), \
          generate_series(1, 25) g WHERE g <= n;";

/// Queue 9101 has a full cap of 12, 9102 has no cap, 9103 is paused, and 9104 has
/// a cap of 4 with 3 free.
async fn fill_four_queues(client: &tokio_postgres::Client) {
    client
        .batch_execute(&format!(
            "SET session_replication_role = replica; \
             INSERT INTO perennial.perennial_claim_routes (route_id, queue_id, kind, execution_mode) \
             SELECT g, g, 1, 1 FROM generate_series(9101, 9104) g; \
             INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
             SELECT g, 50 FROM generate_series(9101, 9104) g; \
             INSERT INTO perennial.perennial_queue_permit_pools \
                 (pool_id, permit_limit, queue_id, kind, stripe_count) \
             VALUES (9101, 12, 9101, 1, 1), (9104, 4, 9104, 1, 1); \
             INSERT INTO perennial.perennial_queue_permit_stripes (pool_id, stripe, capacity, free) \
             VALUES (9101, 1, 12, 0), (9104, 1, 4, 3); \
             INSERT INTO perennial.perennial_queue_pauses (command_id, paused_at, queue_id) \
             VALUES (gen_random_uuid(), now(), 9103); \
             {DUE_ENTRIES} \
             RESET session_replication_role;"
        ))
        .await
        .expect("fill the queues");
}

#[tokio::test]
async fn the_caps_leave_some_work_for_the_seats_and_a_paused_queue_has_none() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let nothing = read_due_work(&fx.core, StatementLog::Off).await;
    assert_eq!(
        nothing.expect("count no work"),
        DueWorkNow {
            waits_for_seat: 0,
            waits_for_cap: 0,
            past_limit: false,
        }
    );
    fill_four_queues(&client).await;

    let due = read_due_work(&fx.core, StatementLog::Off).await;

    // 7 and 3 can start; 25 and 2 are behind a cap.
    assert_eq!(
        due.expect("count the work"),
        DueWorkNow {
            waits_for_seat: 10,
            waits_for_cap: 27,
            past_limit: false,
        }
    );
}

#[tokio::test]
async fn the_count_reads_the_claim_indexes_and_no_queue_whole() {
    let database = crate::test_support::TestDatabase::create().await;
    let client = crate::test_support::connect(database.url()).await;
    fill_attempt_queue(&client).await;

    let plan = plan_in_a_core_session(&client, READ_DUE_WORK.sql()).await;

    for index in [
        "perennial_attempt_queue_claim",
        "perennial_wake_up_queue_claim",
    ] {
        assert!(reads_index(&plan, index), "{index}: {plan:#?}");
    }
    for table in ["perennial_attempt_queue", "perennial_wake_up_queue"] {
        let whole = format!("Seq Scan on {table}");
        assert!(!plan.iter().any(|line| line.contains(&whole)), "{plan:#?}");
    }
}
