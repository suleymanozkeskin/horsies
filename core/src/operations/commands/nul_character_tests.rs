//! A NUL character in the texts of a command.

use crate::catalog::InvalidCallCode;
use crate::core::task::send_types::{SendOnce, SendOnceError};
use crate::model_test_support::refusal_classes::name;
use crate::operations::commands::types::OperatorReason;
use crate::refusal::call_field::CallField;
use crate::refusal::ids::{KeyText, KeyTextRefused};
use crate::refusal::subject::{RegisteredName, RegisteredNameRefused};
use crate::refusal::TextHasNul;

/// A name, a key and a reason refuse a NUL character with its own code, and
/// the length keeps the code of each.
#[test]
fn a_nul_character_has_its_own_code_apart_from_the_length() {
    let nul = TextHasNul { offset: 1 };
    let key = KeyText::new("a\0b".to_owned()).expect_err("a key");
    assert_eq!(key, KeyTextRefused::HasNul(nul));
    assert_eq!(key.invalid_call(), InvalidCallCode::TextHasNul);
    assert_eq!(
        KeyTextRefused::Empty.invalid_call(),
        InvalidCallCode::TextSizeOutOfRange
    );
    let name = RegisteredName::new("a\0b".to_owned()).expect_err("a name");
    assert_eq!(name, RegisteredNameRefused::HasNul(nul));
    assert_eq!(name.invalid_call(), InvalidCallCode::TextHasNul);
    assert_eq!(
        RegisteredNameRefused::Empty.invalid_call(),
        InvalidCallCode::NameInvalid
    );
    let reason = OperatorReason::new("a\0b".to_owned()).expect_err("a reason");
    assert_eq!(
        reason.invalid_call(),
        (InvalidCallCode::TextHasNul, CallField::Reason)
    );
    assert_eq!(
        SendOnce::forever("a\0b"),
        Err(SendOnceError::KeyHasNul(nul))
    );
}
