//! The tests of `workflow_engine::start` that use the layer operations.

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::refusal::CallField;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start_batch, PrepareWorkflowStartConfig, WorkflowStartBatch,
    WorkflowStartItem, WorkflowStartValidationError,
};

#[test]
fn rejects_empty_over_cap_and_duplicate_keys_in_batch() {
    let cfg = PrepareWorkflowStartConfig::default();
    assert_eq!(
        prepare_workflow_start_batch(&WorkflowStartBatch::new(vec![]), &cfg),
        Err(WorkflowStartValidationError::BatchEmpty)
    );

    let mut a = WorkflowStartItem::new("wf.a", Some(1), 1, b"{}".to_vec());
    a.once = Some(SendOnce::new("dup", 60).unwrap());
    let b = a.clone();
    let err = prepare_workflow_start_batch(&WorkflowStartBatch::new(vec![a, b]), &cfg)
        .expect_err("duplicate key must fail");
    assert!(matches!(
        err,
        WorkflowStartValidationError::KeyRepeatedInBatch {
            first_index: 0,
            second_index: 1,
            ..
        }
    ));
    assert_eq!(
        stored_code_in_test(err, CallName::Start),
        Some(StoredRefusalCode::InvalidCall {
            code: InvalidCallCode::KeyRepeatedInBatch,
            field: CallField::Items,
        })
    );
}
