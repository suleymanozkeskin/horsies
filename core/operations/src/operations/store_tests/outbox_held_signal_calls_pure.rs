//! The tests of `broker::outbox::held_signal_calls::pure_tests` that use the layer operations.

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::refusal::CallField;
use perennial_core_store::broker::outbox::held_signal_calls::pure_tests::prepared_signal;
use perennial_core_store::broker::outbox::{encode_held_values, HeldSignalCallError, PayloadBound};
use perennial_core_store::workflow_engine::signals::SignalMatchKey;

#[test]
fn a_payload_over_its_bound_is_refused_by_the_bound_that_the_call_can_read() {
    let prepared = prepared_signal(SignalMatchKey::NoKey);
    let command_id = prepared.request_id;
    let registered = PayloadBound::Registered { limit_bytes: 3 };
    assert!(matches!(
        encode_held_values(None, &prepared, command_id, registered),
        Err(HeldSignalCallError::PayloadOverRegisteredLimit {
            stored_bytes: 6,
            limit_bytes: 3
        })
    ));
    assert_eq!(
        stored_code_in_test(
            HeldSignalCallError::PayloadOverRegisteredLimit {
                stored_bytes: 6,
                limit_bytes: 3
            },
            CallName::Signal
        ),
        Some(StoredRefusalCode::Deploy(
            DeployCode::ValueOverRegisteredLimit
        ))
    );
    let over_maximum = HeldSignalCallError::PayloadOverStoredMaximum {
        stored_bytes: STORED_VALUE_MAXIMUM + 1,
        limit_bytes: STORED_VALUE_MAXIMUM,
    };
    assert_eq!(
        stored_code_in_test(over_maximum, CallName::Signal),
        Some(StoredRefusalCode::InvalidCall {
            code: InvalidCallCode::ValueTooLarge,
            field: CallField::Payload,
        })
    );
}
