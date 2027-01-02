//! Live tests of the list of the published values of a task run. The view of
//! a workflow run tests the list of a workflow run.

use uuid::Uuid;

use super::tests::{register_value_name, send_and_begin, XorCodec};
use super::{
    list_task_published_values, publish_task_value, NamedPublishedValue, PublishTaskValueOutcome,
    PublishTaskValueRequest, StoredPublishedForm, TaskPublishedValueList,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot,
};

const CODEC: XorCodec = XorCodec {
    key: 0x3C,
    erased_root: None,
};

async fn publish(fx: &TaskSendFixture, fence: AttemptFence, value_name_id: i32, json: &str) {
    let request = PublishTaskValueRequest {
        fence,
        retention_class_id: fx.period_14d_class,
        value_name_id,
        value: json.as_bytes().to_vec(),
        codec_root: CodecRoot::task_run(fence.task_run_id),
        stored_value_limit: None,
    };
    let outcome = publish_task_value(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &request,
        Some(&CODEC),
    )
    .await
    .expect("the publish answers");
    assert!(
        matches!(outcome, PublishTaskValueOutcome::Published { .. }),
        "{outcome:?}"
    );
}

async fn listed(
    fx: &TaskSendFixture,
    task_run_id: Uuid,
    stored_bytes_maximum: usize,
) -> Vec<NamedPublishedValue> {
    let list = list_task_published_values(
        &fx.core,
        StatementLog::Off,
        task_run_id,
        fx.period_14d_class,
        stored_bytes_maximum,
    )
    .await
    .expect("the list reads");
    match list {
        TaskPublishedValueList::Listed(values) => values,
        TaskPublishedValueList::MissingLeaf { leaf_name } => panic!("no leaf {leaf_name}"),
    }
}

#[tokio::test]
async fn a_task_run_lists_its_latest_values_by_name_with_their_stored_form() {
    let fx = TaskSendFixture::new().await;
    let stage = register_value_name(&fx, "plain_task", "stage").await;
    let progress = register_value_name(&fx, "plain_task", "progress").await;
    let (task_run_id, fence) = send_and_begin(&fx, "listed-values").await;
    assert_eq!(listed(&fx, task_run_id, 1_024).await, Vec::new());
    publish(&fx, fence, stage, "\"charging\"").await;
    publish(&fx, fence, progress, "{\"pct\":30}").await;
    publish(&fx, fence, progress, "{\"pct\":100}").await;

    let values = listed(&fx, task_run_id, 1_024).await;

    let read_as = CodecContext::new(CodecRole::PublishedValue, CodecRoot::task_run(task_run_id));
    let shown: Vec<_> = values
        .iter()
        .map(|value| match &value.form {
            StoredPublishedForm::Loaded { stored, context } => {
                assert_eq!(*context, read_as);
                let plain = decode_stored_bytes(Some(&CODEC), stored, context).expect("decodes");
                (
                    value.name.as_str(),
                    value.publish_count,
                    String::from_utf8(plain).expect("the JSON text"),
                )
            }
            StoredPublishedForm::AboveAskedSize { stored_bytes } => {
                panic!("{} has {stored_bytes} bytes", value.name)
            }
            StoredPublishedForm::WorkEndGone { task_run_id } => {
                panic!("{} lost the end of the task run {task_run_id}", value.name)
            }
        })
        .collect();
    assert_eq!(
        shown,
        vec![
            ("progress", 2, "{\"pct\":100}".to_owned()),
            ("stage", 1, "\"charging\"".to_owned()),
        ]
    );
}

#[tokio::test]
async fn a_value_above_the_asked_size_is_not_loaded_and_the_others_are() {
    let fx = TaskSendFixture::new().await;
    let small = register_value_name(&fx, "plain_task", "a_small_one").await;
    let large = register_value_name(&fx, "plain_task", "b_large_one").await;
    let (task_run_id, fence) = send_and_begin(&fx, "large-value").await;
    publish(&fx, fence, small, "1").await;
    let text = format!("\"{}\"", "x".repeat(4_000));
    publish(&fx, fence, large, &text).await;

    let values = listed(&fx, task_run_id, 1_024).await;

    let [first, second] = values.as_slice() else {
        panic!("two values: {values:?}");
    };
    assert!(matches!(first.form, StoredPublishedForm::Loaded { .. }));
    assert_eq!(
        second.form,
        StoredPublishedForm::AboveAskedSize {
            stored_bytes: text.len() + 1
        }
    );
}
