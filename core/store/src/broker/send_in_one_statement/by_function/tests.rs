//! Tests of the function `perennial_send_one_task_run` on a session of its own: what a call that
//! writes nothing leaves in the transaction of its caller.

use tokio_postgres::Client;

use crate::history::identity::uuid7::mint_task_id;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::defaults::LOCK_NS_ID_RANGE;

/// The arguments of a send of the plain task that the function writes, as SQL. `$1` is the
/// retention class, `$2` the id of the run, and `$3` to `$6` what a read of the registry gave: its
/// digest, the task, the options and the route.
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
    ("p_registry_digest", "$3::uuid"),
    ("p_task_name_id", "$4::integer"),
    ("p_options_id", "$5::integer"),
    ("p_route_id", "$6::integer"),
    ("p_route_has_priority", "false"),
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
    ("p_doorbell_payload", "'send'"),
    ("p_latest_time", "now() + interval '1 year'"),
];

/// For each check of the function, a value with which it stops the send.
const STOPPED: [(&str, &str); 8] = [
    // Another digest. The text names `$3`, because the server must know the type of each parameter.
    ("p_registry_digest", "md5($3::uuid::text)::uuid"),
    ("p_priority", "51::smallint"),
    ("p_stored_bytes", "1048577"),
    ("p_deadline", "now() - interval '1 hour'"),
    ("p_deadline", "now() + interval '2 years'"),
    ("p_due_at", "now() + interval '2 years'"),
    ("p_id_time", "now() - interval '1 day'"),
    ("p_installation_id", "gen_random_uuid()"),
];

/// Calls the function with [`WRITTEN`], and with `changed` in the place of its value, in a
/// transaction that rolls back. Gives the runs that it wrote and the locks of id ranges that
/// the transaction held after it.
async fn called(
    (fixture, session): (&TaskSendFixture, &Client),
    changed: Option<(&str, &str)>,
) -> (i64, i64) {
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
    let class = fixture.period_14d_class;
    let target = fixture
        .plain_task
        .target("plain_task", None)
        .expect("a route on its queue");
    let registry = target.registry.stored();
    let ids = [target.task_name_id, target.options_id, target.route_id];
    let written = session
        .query_one(&call, &[&class, &run, &registry, &ids[0], &ids[1], &ids[2]])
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
    let on = (&fixture, &session);

    assert_eq!(called(on, None).await, (1, 1), "the send");
    for changed in STOPPED {
        assert_eq!(called(on, Some(changed)).await, (0, 0), "{changed:?}");
    }
}

/// A sender that knows that the registration gave the route the priority says so, and then the
/// function does not look for the pair: it writes the run of a route that has none.
#[tokio::test]
async fn the_function_looks_for_the_priority_of_the_route_only_when_the_sender_does_not_know_it() {
    let fixture = TaskSendFixture::new().await;
    let session = crate::test_support::connect(fixture.pool.url()).await;
    let on = (&fixture, &session);
    let no_pairs = session
        .execute("DELETE FROM perennial.perennial_route_priorities", &[])
        .await
        .expect("delete the pairs");
    assert!(no_pairs > 0, "the registration wrote pairs");

    assert_eq!(called(on, None).await, (0, 0));
    let known = ("p_route_has_priority", "true");
    assert_eq!(called(on, Some(known)).await, (1, 1));
}
