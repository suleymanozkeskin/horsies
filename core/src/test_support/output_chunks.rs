//! Helpers of the tests of `broker::output_chunks`.

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::lifecycle::AttemptFence;
use uuid::Uuid;

pub(crate) async fn send_and_begin(fx: &TaskSendFixture, tag: &str) -> (Uuid, AttemptFence) {
    let cfg = PrepareSendConfig::default();
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, tag.as_bytes().to_vec());
    let ans = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepare_task_send(&item, &cfg).unwrap(),
        SendMode::Fresh,
    )
    .await
    .unwrap();
    let task_run_id = match ans.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let worker_id = fx.ids.worker_id;
    let gen: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, \
             worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = 1 \
         WHERE task_run_id = $1 AND state = 1 \
         RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let fence = AttemptFence::new(task_run_id, gen, worker_id, 1).unwrap();
    (task_run_id, fence)
}
