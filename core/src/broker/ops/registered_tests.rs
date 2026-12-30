//! The registered workflow read against PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::registered::{
    read_registered_workflow, RegisteredWorkflowError, RegisteredWorkflowRead,
};
use crate::broker::core_rows::StatementLog;
use crate::workflow_engine::port_tests::support::GraphTestHarness;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;

async fn read(
    harness: &GraphTestHarness,
    name: &str,
    version: Option<i16>,
) -> Result<RegisteredWorkflowRead, RegisteredWorkflowError> {
    read_registered_workflow(&harness.pool, StatementLog::Off, name, version).await
}

#[tokio::test]
async fn a_registered_workflow_lists_its_versions_with_queue_and_mode() {
    let harness = GraphTestHarness::default_harness().await;
    let found = read(&harness, "wf.main", None).await.expect("read");
    let RegisteredWorkflowRead::Found(workflow) = found else {
        panic!("expected Found, got {found:?}")
    };
    assert_eq!(workflow.name, "wf.main");
    assert_eq!(workflow.form, WorkflowForm::Graph);
    assert_eq!(workflow.versions.len(), 1);
    let version = &workflow.versions[0];
    assert_eq!(version.version, 1);
    assert_eq!(version.queue, "default");
    assert_eq!(version.execution, ExecutionMode::SharedAsync);
    let age = chrono::Utc::now() - version.registered_at;
    assert!(
        age >= chrono::TimeDelta::seconds(-5) && age <= chrono::TimeDelta::minutes(10),
        "registered_at is the time of the registration, got {}",
        version.registered_at
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_version_filter_reads_one_version_and_an_absent_one_is_named() {
    let harness = GraphTestHarness::default_harness().await;
    let one = read(&harness, "wf.main", Some(1)).await.expect("read");
    assert!(matches!(one, RegisteredWorkflowRead::Found(found) if found.versions.len() == 1));
    let missing_version = read(&harness, "wf.main", Some(9)).await.expect("read");
    assert_eq!(
        missing_version,
        RegisteredWorkflowRead::NoSuchVersion {
            name: "wf.main".to_owned(),
            version: 9
        }
    );
    let missing = read(&harness, "wf.never", None).await.expect("read");
    assert_eq!(
        missing,
        RegisteredWorkflowRead::NoSuchWorkflow {
            name: "wf.never".to_owned()
        }
    );
    harness.teardown().await;
}

#[tokio::test]
async fn a_name_out_of_range_is_refused() {
    let harness = GraphTestHarness::default_harness().await;
    let refusal = read(&harness, "", None).await.expect_err("an empty name");
    assert!(matches!(
        refusal,
        RegisteredWorkflowError::InvalidName { actual_bytes: 0 }
    ));
    harness.teardown().await;
}
