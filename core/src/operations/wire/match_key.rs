//! The match key of a send or a wait of a signal, with the declaration of the
//! signal: `{"declared": "REQUIRED", "key": "order-7"}`.
//!
//! The reader compares the two ([`MatchKeyRule::take`]), so each call that has
//! a match key refuses the wrong form in one place, and a value of
//! [`MatchKeyWire`] always has the form of its declaration.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use crate::core::defaults::MATCH_KEY_PLAIN_MAXIMUM;
use crate::operations::wire::context::scalars::read_plain_member;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::Text;
use crate::operations::wire::shape::{WireField, WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::workflow_engine::signals::{MatchKeyRule, SignalMatchKey};

/// The text of a match key.
pub type MatchKeyText = Text<MATCH_KEY_PLAIN_MAXIMUM>;

const NOT_TAKEN: &str = "NOT_TAKEN";
const REQUIRED: &str = "REQUIRED";

impl WireShape for MatchKeyRule {
    const SHAPE: WireType = WireType::Choice(&[NOT_TAKEN, REQUIRED]);
}

impl ReadWire for MatchKeyRule {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match from.text()? {
            NOT_TAKEN => Ok(Self::NotTaken),
            REQUIRED => Ok(Self::Required),
            _ => Err(from.shape(ShapeCause::VariantUnknown)),
        }
    }
}

/// The match key of one send or one wait, in the form of its declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MatchKeyWire {
    /// The signal takes no match key.
    NoKey {},
    /// The signal requires a match key.
    Key { key: MatchKeyText },
}

impl WireShape for MatchKeyWire {
    const SHAPE: WireType = WireType::Record(&[
        WireField {
            name: "declared",
            ty: MatchKeyRule::SHAPE,
            presence: MatchKeyRule::PRESENCE,
        },
        WireField {
            name: "key",
            ty: <Option<MatchKeyText>>::SHAPE,
            presence: <Option<MatchKeyText>>::PRESENCE,
        },
    ]);
}

impl ReadWire for MatchKeyWire {
    /// Errors: a refusal of the text of the key; `SIGNAL_MATCH_KEY_MISSING` or
    /// `SIGNAL_MATCH_KEY_NOT_TAKEN` for a key that the declaration does not
    /// allow.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["declared", "key"])?;
        let declared: MatchKeyRule = read_plain_member(from, "declared")?;
        let given: Option<MatchKeyText> = read_plain_member(from, "key")?;
        match declared.take(given) {
            Ok(None) => Ok(Self::NoKey {}),
            Ok(Some(key)) => Ok(Self::Key { key }),
            Err(refused) => Err(from.refuse(refused.invalid_call(), refused.to_string())),
        }
    }
}

impl WriteWire for MatchKeyWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self {
            Self::NoKey {} => json!({ "declared": NOT_TAKEN, "key": null }),
            Self::Key { key } => json!({ "declared": REQUIRED, "key": key.0 }),
        }
    }
}

impl From<MatchKeyWire> for SignalMatchKey {
    fn from(wire: MatchKeyWire) -> Self {
        match wire {
            MatchKeyWire::NoKey {} => Self::NoKey,
            MatchKeyWire::Key { key } => Self::Key(key.0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::InvalidCallCode;
    use crate::operations::wire::read::ValueArea;

    fn read(value: &Value) -> Result<MatchKeyWire, ReadFailure> {
        MatchKeyWire::read(&Reader::root(value, ValueArea::new(&[])))
    }

    fn refused_code(value: &Value) -> InvalidCallCode {
        match read(value) {
            Err(ReadFailure::Value(refused)) => refused.code,
            other => panic!("a refusal of the value, not {other:?}"),
        }
    }

    #[test]
    fn a_key_of_the_declared_form_is_read_and_written_back() {
        for (value, expected) in [
            (
                json!({ "declared": "NOT_TAKEN", "key": null }),
                MatchKeyWire::NoKey {},
            ),
            (
                json!({ "declared": "REQUIRED", "key": "order-7" }),
                MatchKeyWire::Key {
                    key: Text("order-7".to_owned()),
                },
            ),
        ] {
            assert_eq!(read(&value), Ok(expected.clone()));
            assert_eq!(expected.write(&mut WireOut::default()), value);
        }
    }

    #[test]
    fn a_signal_that_requires_a_key_refuses_a_call_with_none() {
        assert_eq!(
            refused_code(&json!({ "declared": "REQUIRED", "key": null })),
            InvalidCallCode::SignalMatchKeyMissing
        );
    }

    #[test]
    fn a_signal_that_takes_no_key_refuses_a_call_with_one() {
        assert_eq!(
            refused_code(&json!({ "declared": "NOT_TAKEN", "key": "order-7" })),
            InvalidCallCode::SignalMatchKeyNotTaken
        );
    }

    #[test]
    fn a_key_over_its_bound_keeps_the_code_of_the_size() {
        let long = "k".repeat(MATCH_KEY_PLAIN_MAXIMUM + 1);
        assert_eq!(
            refused_code(&json!({ "declared": "REQUIRED", "key": long })),
            InvalidCallCode::TextSizeOutOfRange
        );
    }

    #[test]
    fn a_call_with_no_declaration_is_a_defect_of_the_client() {
        assert!(matches!(
            read(&json!({ "key": "order-7" })),
            Err(ReadFailure::Shape(_))
        ));
    }
}
