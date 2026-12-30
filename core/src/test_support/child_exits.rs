//! Helpers of the tests of `broker::ops::child_exits_tests`.

/// Inserts one incident of `worker_id`, `minutes_ago` minutes old.
pub(crate) async fn insert_incident(
    client: &tokio_postgres::Client,
    worker_id: i32,
    exit_kind: i16,
    exit_value: Option<i32>,
    minutes_ago: i32,
) {
    client
        .execute(
            "INSERT INTO perennial.perennial_child_process_incidents ( \
                 incident_id, at, worker_id, exit_value, execution_mode, exit_kind, \
                 suspect_count, suspects \
             ) VALUES ( \
                 nextval('perennial.perennial_child_process_incident_id'), \
                 perennial.perennial_now() - ($1::int * interval '1 minute'), $2, $3, 2, $4, \
                 2, E'\\\\x01'::bytea \
             )",
            &[&minutes_ago, &worker_id, &exit_value, &exit_kind],
        )
        .await
        .expect("insert an incident");
}
