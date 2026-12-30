//! A task run that has failed, for the tests that run one again.

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;

/// Sends the run `item`, begins its attempt and ends it failed. The input may
/// have any size that the registered limit accepts.
pub(crate) async fn failed_run_of(fixture: &TaskSendFixture, item: &TaskSendItem) -> Uuid {
    sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         VALUES (9101, 'CUSTOM_FAIL') ON CONFLICT (code) DO NOTHING",
    )
    .execute(&fixture.pool)
    .await
    .expect("seed an error code");
    let config = PrepareSendConfig::default().with_stored_value_limit(STORED_VALUE_MAXIMUM);
    let prepared = prepare_task_send(item, &config).expect("prepares");
    let sent = send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the source sends");
    let id = match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(id)
    .bind(fixture.ids.worker_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("begin the attempt");
    let _status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_FAIL', \
             p_error_message => 'boom')",
    )
    .bind(id)
    .bind(item.retention_class_id)
    .bind(fixture.ids.worker_id)
    .bind(generation)
    .fetch_one(&fixture.pool)
    .await
    .expect("end the run failed");
    id
}
