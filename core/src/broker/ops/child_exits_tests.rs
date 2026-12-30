//! The child exit read against PostgreSQL: the incidents of each unreaped
//! worker, grouped by exit kind.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::child_exits::read_child_exits;
use crate::broker::core_rows::StatementLog;
use crate::broker::worker_state_read_tests::insert_worker;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::catalog::ChildProcessExitKind;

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

/// The latest incident of a group names the value; a worker that the
/// reaper finished is not listed.
#[tokio::test]
async fn the_exits_group_by_worker_and_kind_with_the_latest_value() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let worker = fixture.ids.worker_id;
    insert_incident(&client, worker, 1, Some(9), 30).await;
    insert_incident(&client, worker, 1, Some(11), 5).await;
    insert_incident(&client, worker, 4, None, 10).await;
    let reaped = insert_worker(&client, false, false).await;
    insert_incident(&client, reaped, 3, Some(1), 1).await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now(), reaped_at = perennial.perennial_now() \
             WHERE worker_id = $1",
            &[&reaped],
        )
        .await
        .expect("reap the second worker");

    let groups = read_child_exits(&fixture.core, StatementLog::Off)
        .await
        .expect("read the exits");
    let summary: Vec<(i32, ChildProcessExitKind, Option<i32>, u64)> = groups
        .iter()
        .map(|group| {
            (
                group.worker_id,
                group.latest_exit.kind,
                group.latest_exit.value,
                group.incidents,
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            (worker, ChildProcessExitKind::OsSignal, Some(11), 2),
            (worker, ChildProcessExitKind::ProtocolViolation, None, 1),
        ]
    );
}

/// A database with no incident lists no group.
#[tokio::test]
async fn a_database_without_incidents_lists_no_exit_group() {
    let fixture = TaskSendFixture::new().await;
    let groups = read_child_exits(&fixture.core, StatementLog::Off)
        .await
        .expect("read the exits");
    assert!(groups.is_empty());
}
