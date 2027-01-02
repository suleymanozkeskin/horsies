//! The published values of a task run in the tests of the family.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::refusal::TaskRunId;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::published_values::{publish_task_value, PublishTaskValueRequest};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

use super::support::begin_attempt;

/// Registers the published value `progress` for `plain_task` and gives its id.
pub(super) async fn register_progress(fx: &TaskSendFixture) -> i32 {
    let task_name_id = fx.ids.task_names["plain_task"];
    sql::query_scalar(
        "INSERT INTO perennial.perennial_value_names (value_name_id, owner_kind, task_name_id, name)          VALUES ((SELECT coalesce(max(value_name_id), 0) + 1 FROM perennial.perennial_value_names), 1, $1, 'progress')          RETURNING value_name_id",
    )
    .bind(task_name_id)
    .fetch_one(&fx.pool)
    .await
    .expect("register the published value name")
}

/// Begins the attempt of `run` and publishes `value` as `progress`.
pub(super) async fn publish_progress(fx: &TaskSendFixture, run: TaskRunId, value: &[u8]) {
    let generation = begin_attempt(fx, run).await;
    publish_again(fx, run, generation, value).await;
}

/// Publishes `value` as `progress` under the claim `generation` of `run`.
pub(super) async fn publish_again(
    fx: &TaskSendFixture,
    run: TaskRunId,
    generation: i64,
    value: &[u8],
) {
    let value_name_id: i32 = sql::query_scalar(
        "SELECT value_name_id FROM perennial.perennial_value_names WHERE owner_kind = 1 AND name = 'progress'",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("read the value name id");
    let fence = AttemptFence::new(run.uuid(), generation, fx.ids.worker_id, 1).expect("a fence");
    publish_task_value(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &PublishTaskValueRequest {
            fence,
            retention_class_id: fx.period_14d_class,
            value_name_id,
            value: value.to_vec(),
            codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
                fence.task_run_id,
            ),
            stored_value_limit: None,
        },
        None,
    )
    .await
    .expect("publish the value");
}
