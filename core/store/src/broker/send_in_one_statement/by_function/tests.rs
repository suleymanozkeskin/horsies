//! Tests of the function `perennial_send_one_task_run` on a session of its own: what a call that
//! writes nothing leaves in the transaction of its caller.

use tokio_postgres::Client;

use crate::history::identity::uuid7::mint_task_id;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::defaults::LOCK_NS_ID_RANGE;

/// The arguments of a send of the plain task that the function writes, as SQL. `$1` is the
/// retention class, and `$2` the id of the run.
const WRITTEN: [(&str, &str); 33] = [
    ("p_id", "$2::uuid"),
    ("p_request_digest", "gen_random_uuid()"),
    ("p_trace_id", "NULL"),
    ("p_sent_at", "now()"),
    ("p_due_at", "NULL"),
    ("p_due_after_micros", "0"),
    ("p_deadline", "NULL"),
    ("p_deadline_after_micros", "NULL"),
    ("p_deadline_scope", "NULL"),
    ("p_priority", "50::smallint"),
    ("p_max_attempts", "1::smallint"),
    ("p_retention_class_id", "$1::smallint"),
    ("p_has_id_ranges", "true"),
    ("p_input", "'\\x0031'::bytea"),
    ("p_trace_carrier", "NULL"),
    ("p_stored_bytes", "2"),
    ("p_task_name", "'plain_task'"),
    ("p_queue_name", "NULL"),
    ("p_options_id", "NULL"),
    ("p_queue_priority", "NULL"),
    ("p_task_retention_class_id", "NULL"),
    ("p_installation_id", "NULL"),
    ("p_call_lock", "NULL"),
    ("p_id_time", "now()"),
    ("p_clock_skew_micros", "300000000"),
    ("p_origin", "1::smallint"),
    ("p_sent_by_run_id", "NULL"),
    ("p_sent_by_step_seq", "NULL"),
    ("p_claim_worker_id", "NULL"),
    ("p_claim_generation", "NULL"),
    ("p_claim_attempt", "NULL"),
    ("p_doorbell_prefix", "'perennial_route_'"),
    ("p_doorbell_payload", "'send'"),
];

/// For each check of the function, a value with which it stops the send.
const STOPPED: [(&str, &str); 9] = [
    ("p_task_name", "'no_such_task'"),
    ("p_queue_name", "'no_such_queue'"),
    ("p_options_id", "-1"),
    ("p_queue_priority", "51::smallint"),
    ("p_priority", "51::smallint"),
    ("p_stored_bytes", "1048577"),
    ("p_deadline", "now() - interval '1 hour'"),
    ("p_id_time", "now() - interval '1 day'"),
    ("p_installation_id", "gen_random_uuid()"),
];

/// Calls the function with [`WRITTEN`], and with `changed` in the place of its value, in a
/// transaction that rolls back. Gives the runs that it wrote and the locks of id ranges that
/// the transaction held after it.
async fn called(session: &Client, class: i16, changed: Option<(&str, &str)>) -> (i64, i64) {
    let arguments = WRITTEN.map(|(name, value)| match changed {
        Some((other, another_value)) if other == name => format!("{name} => {another_value}"),
        Some(_) | None => format!("{name} => {value}"),
    });
    let call = format!(
        "SELECT count(*) FROM perennial.perennial_send_one_task_run({})",
        arguments.join(", ")
    );
    session.batch_execute("BEGIN").await.expect("begin");
    let run = mint_task_id().expect("the clock gives a run id");
    let written = session
        .query_one(&call, &[&class, &run])
        .await
        .unwrap_or_else(|cause| panic!("{changed:?}: {cause:?}"));
    let held = session
        .query_one(
            "SELECT count(*) FROM pg_locks \
             WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND classid = $1::int8::oid",
            &[&i64::from(LOCK_NS_ID_RANGE)],
        )
        .await
        .expect("read the locks");
    session.batch_execute("ROLLBACK").await.expect("roll back");
    (written.get(0), held.get(0))
}

/// A call in the transaction of an app holds the lock of the id range of its run up to the end
/// of that transaction, and the close of the range then comes later. A call that writes nothing
/// takes no such lock, whichever check stops it.
#[tokio::test]
async fn a_call_that_writes_nothing_holds_no_lock_of_an_id_range() {
    let fixture = TaskSendFixture::new().await;
    let session = crate::test_support::connect(fixture.pool.url()).await;
    let class = fixture.period_14d_class;
    session
        .batch_execute(
            "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
             SELECT route_id, 50 FROM perennial.perennial_claim_routes WHERE kind = 1",
        )
        .await
        .expect("give each route its priority");

    assert_eq!(called(&session, class, None).await, (1, 1), "the send");
    for changed in STOPPED {
        assert_eq!(
            called(&session, class, Some(changed)).await,
            (0, 0),
            "{changed:?}"
        );
    }
}
