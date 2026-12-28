//! The worker drain request against PostgreSQL: each outcome and refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::drain::{
    drain_worker, DrainError, DrainOutcome, DrainWorkerRequest, OPERATOR_COMMAND_WORKER_DRAIN,
};
use crate::broker::core_rows::StatementLog;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::test_support::task_send_fixture::TaskSendFixture;

fn request(worker_id: i32, command_id: Uuid) -> DrainWorkerRequest {
    DrainWorkerRequest {
        worker_id,
        command_id,
        operator_reason: "deploy".to_owned(),
    }
}

fn command_id() -> Uuid {
    mint_workflow_id().expect("a command id")
}

async fn drain(
    fixture: &TaskSendFixture,
    request: &DrainWorkerRequest,
) -> Result<DrainOutcome, DrainError> {
    drain_worker(&fixture.core, StatementLog::Off, request).await
}

async fn command_rows(fixture: &TaskSendFixture) -> i64 {
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_operator_commands WHERE kind = $1",
            &[&OPERATOR_COMMAND_WORKER_DRAIN],
        )
        .await
        .expect("count the drain commands")
        .get(0)
}

#[tokio::test]
async fn a_drain_of_a_live_worker_sets_the_request_and_writes_the_command_row() {
    let fixture = TaskSendFixture::new().await;
    let id = command_id();
    let outcome = drain(&fixture, &request(fixture.ids.worker_id, id))
        .await
        .expect("drain the worker");
    let DrainOutcome::Applied { requested_at } = outcome else {
        panic!("expected Applied, got {outcome:?}")
    };
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let row = client
        .query_one(
            "SELECT drain_requested_at, drain_command_id FROM perennial.perennial_workers \
             WHERE worker_id = $1",
            &[&fixture.ids.worker_id],
        )
        .await
        .expect("read the worker");
    assert_eq!(row.get::<_, chrono::DateTime<chrono::Utc>>(0), requested_at);
    assert_eq!(row.get::<_, Uuid>(1), id);
    assert_eq!(command_rows(&fixture).await, 1);
}

#[tokio::test]
async fn a_repeat_of_the_same_command_answers_already_applied_and_writes_nothing() {
    let fixture = TaskSendFixture::new().await;
    let id = command_id();
    let first = drain(&fixture, &request(fixture.ids.worker_id, id))
        .await
        .expect("first drain");
    let DrainOutcome::Applied { requested_at } = first else {
        panic!("expected Applied, got {first:?}")
    };
    let again = drain(&fixture, &request(fixture.ids.worker_id, id))
        .await
        .expect("repeat");
    assert_eq!(
        again,
        DrainOutcome::AlreadyApplied {
            applied_at: requested_at
        }
    );
    assert_eq!(command_rows(&fixture).await, 1);
}

#[tokio::test]
async fn a_second_command_on_a_draining_worker_changes_nothing() {
    let fixture = TaskSendFixture::new().await;
    let first = drain(&fixture, &request(fixture.ids.worker_id, command_id()))
        .await
        .expect("first drain");
    let DrainOutcome::Applied { requested_at } = first else {
        panic!("expected Applied, got {first:?}")
    };
    let second = drain(&fixture, &request(fixture.ids.worker_id, command_id()))
        .await
        .expect("second drain");
    assert_eq!(second, DrainOutcome::AlreadyDraining { requested_at });
    assert_eq!(command_rows(&fixture).await, 1);
}

#[tokio::test]
async fn a_drain_of_an_unknown_worker_is_refused() {
    let fixture = TaskSendFixture::new().await;
    let unknown = fixture.ids.worker_id + 1_000;
    let refusal = drain(&fixture, &request(unknown, command_id()))
        .await
        .expect_err("an unknown worker");
    assert!(
        matches!(refusal, DrainError::WorkerNotFound { worker_id } if worker_id == unknown),
        "{refusal:?}"
    );
    assert_eq!(command_rows(&fixture).await, 0);
}

#[tokio::test]
async fn a_drain_of_a_declared_dead_worker_is_refused() {
    let fixture = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = perennial.perennial_now() WHERE worker_id = $1",
            &[&fixture.ids.worker_id],
        )
        .await
        .expect("declare the worker dead");
    let refusal = drain(&fixture, &request(fixture.ids.worker_id, command_id()))
        .await
        .expect_err("a dead worker");
    assert!(
        matches!(refusal, DrainError::WorkerAlreadyDeclaredDead { .. }),
        "{refusal:?}"
    );
    assert_eq!(command_rows(&fixture).await, 0);
}

#[tokio::test]
async fn a_command_id_of_another_subject_is_refused_as_reused() {
    let fixture = TaskSendFixture::new().await;
    let id = command_id();
    drain(&fixture, &request(fixture.ids.worker_id, id))
        .await
        .expect("first drain");
    let other = fixture.ids.worker_id + 1;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_workers (worker_id, beat_count, booted_at, alive_at, pid, \
                 hostname, process_name, capabilities, schema_version, death_span, settle_span, claim_lease) \
             VALUES ($1, 0, perennial.perennial_now(), perennial.perennial_now(), 1, 'h', 'p', E'\\\\x01'::bytea, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds')",
            &[&other],
        )
        .await
        .expect("insert a second worker");
    let refusal = drain(&fixture, &request(other, id))
        .await
        .expect_err("the id names another worker");
    assert!(
        matches!(refusal, DrainError::CommandIdReused { .. }),
        "{refusal:?}"
    );
}

#[tokio::test]
async fn a_reason_or_command_id_out_of_range_is_refused_before_the_database() {
    let fixture = TaskSendFixture::new().await;
    let empty = DrainWorkerRequest {
        operator_reason: String::new(),
        ..request(fixture.ids.worker_id, command_id())
    };
    assert!(matches!(
        drain(&fixture, &empty).await,
        Err(DrainError::InvalidOperatorReason { actual_bytes: 0 })
    ));
    let not_v7 = request(fixture.ids.worker_id, Uuid::nil());
    assert!(matches!(
        drain(&fixture, &not_v7).await,
        Err(DrainError::InvalidCommandId { .. })
    ));
}
