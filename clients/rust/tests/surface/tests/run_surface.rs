//! Runtime checks of the real `horsies` crate on the definitions that the control build of this crate compiles.

use horsies::{HorsiesError, RetryCondition};
use horsies_surface_tests::fixtures::ChargeError;

#[test]
fn error_codes_match_the_derive_output() {
    let declined = ChargeError::CardDeclined {
        code: "declined".to_owned(),
    };
    assert_eq!(declined.code(), "CARD_DECLINED");
    assert_eq!(ChargeError::GatewayTimeout.code(), "GATEWAY_TIMEOUT");
}

#[test]
fn retry_condition_text_is_stable() {
    assert_eq!(RetryCondition::Later.text(), "LATER");
    assert_eq!(RetryCondition::SameCallAgain.text(), "SAME_CALL_AGAIN");
}
