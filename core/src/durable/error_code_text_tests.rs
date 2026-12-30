//! The error codes that the engine writes.

use perennial_core_model::core::task::error::ErrorCodeText;

/// Every code that the engine writes passes the check of the stored
/// catalog of error codes, so no engine write is refused.
#[test]
fn every_code_that_the_engine_writes_is_an_error_code_text() {
    let workflow_codes = [
        crate::durable::ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
        crate::durable::ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
        perennial_core_model::catalog::ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
        perennial_core_model::catalog::ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH,
    ];
    let engine = perennial_core_model::catalog::engine_written_error_codes();
    assert!(!engine.is_empty());
    for code in engine.into_iter().chain(workflow_codes) {
        assert_eq!(
            ErrorCodeText::parse(code).map(|text| text.to_string()),
            Ok(code.to_owned()),
            "{code}"
        );
    }
}
