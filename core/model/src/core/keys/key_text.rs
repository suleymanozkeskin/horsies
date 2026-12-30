//! The canonical key text of a run limit keyed by an input field: the plain
//! JSON text of a JSON string or of a signed 64-bit integer. One key value has
//! one key text on every path that makes a key (a send, a recorded call, the
//! scheduler, a graph node).

use serde_json::Value;

use crate::core::codec::object_members;

/// The canonical key text bytes, already checked and written as canonical JSON
/// (or as the decimal digits of a signed 64-bit integer). Only
/// [`canonical_key_text`] and [`canonical_key_text_of_value`] make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalKeyText(Vec<u8>);

impl CanonicalKeyText {
    /// The canonical key text bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The canonical key text bytes, owned.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

/// The kind of a JSON value that is not a canonical key text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyTextKind {
    /// A number that is not an integer (a fraction or an exponent form).
    NonIntegerNumber,
    /// Negative zero (`-0`), which is not the canonical integer text `0`.
    NegativeZero,
    /// An integer outside the signed 64-bit range.
    IntegerOutsideSigned64,
    Boolean,
    Null,
    Array,
    Object,
}

impl std::fmt::Display for KeyTextKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::NonIntegerNumber => "a non-integer number",
            Self::NegativeZero => "not the canonical integer text",
            Self::IntegerOutsideSigned64 => "an integer outside the signed 64-bit range",
            Self::Boolean => "a boolean",
            Self::Null => "null",
            Self::Array => "an array",
            Self::Object => "an object",
        })
    }
}

/// Why a value is not a canonical key text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeyTextRefusal {
    /// The bytes are not strict JSON.
    #[error("the key value is not JSON text: {cause}")]
    NotJson { cause: String },
    /// The value is JSON of a kind that has no canonical key text.
    #[error("a run limit key is a JSON text or a signed 64-bit integer, not {kind}")]
    Kind { kind: KeyTextKind },
}

/// Why the input of a run gives no key for a run limit keyed by an input field.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InputFieldKeyRefusal {
    /// The input is not a strict JSON object, so it has no fields.
    #[error("the input is no JSON object with the run limit key field {field:?}: {cause}")]
    InputNotAnObject { field: String, cause: String },
    /// The input has no top-level field of this name.
    #[error("the input has no field {field:?}, which keys the run limit")]
    FieldMissing { field: String },
    /// The value of the field is no canonical key text.
    #[error("the field {field:?}: {refused}")]
    ValueIsNoKey {
        field: String,
        refused: KeyTextRefusal,
    },
}

/// The canonical key text of the top-level field `field` of the plain input
/// JSON `input`.
///
/// Errors: [`InputFieldKeyRefusal`]. Pure.
pub fn input_field_key_text(
    input: &[u8],
    field: &str,
) -> Result<CanonicalKeyText, InputFieldKeyRefusal> {
    let not_an_object = |cause: String| InputFieldKeyRefusal::InputNotAnObject {
        field: field.to_owned(),
        cause,
    };
    let text = std::str::from_utf8(input).map_err(|cause| not_an_object(cause.to_string()))?;
    let members = object_members(text).map_err(|cause| not_an_object(cause.to_string()))?;
    let Some((_, value)) = members.iter().find(|(name, _)| name == field) else {
        return Err(InputFieldKeyRefusal::FieldMissing {
            field: field.to_owned(),
        });
    };
    canonical_key_text(value.as_bytes()).map_err(|refused| InputFieldKeyRefusal::ValueIsNoKey {
        field: field.to_owned(),
        refused,
    })
}

/// The canonical key text of the JSON value `value`.
///
/// Errors: [`KeyTextRefusal::Kind`] for a value that is neither a JSON string
/// nor a signed 64-bit integer.
pub fn canonical_key_text_of_value(value: &Value) -> Result<CanonicalKeyText, KeyTextRefusal> {
    match value {
        Value::String(text) => serde_json::to_vec(text)
            .map(CanonicalKeyText)
            .map_err(|cause| KeyTextRefusal::NotJson {
                cause: cause.to_string(),
            }),
        Value::Number(number) => match number.as_i64() {
            Some(integer) => Ok(CanonicalKeyText(integer.to_string().into_bytes())),
            None if number.is_f64() => Err(KeyTextRefusal::Kind {
                kind: KeyTextKind::NonIntegerNumber,
            }),
            None => Err(KeyTextRefusal::Kind {
                kind: KeyTextKind::IntegerOutsideSigned64,
            }),
        },
        Value::Bool(_) => Err(KeyTextRefusal::Kind {
            kind: KeyTextKind::Boolean,
        }),
        Value::Null => Err(KeyTextRefusal::Kind {
            kind: KeyTextKind::Null,
        }),
        Value::Array(_) => Err(KeyTextRefusal::Kind {
            kind: KeyTextKind::Array,
        }),
        Value::Object(_) => Err(KeyTextRefusal::Kind {
            kind: KeyTextKind::Object,
        }),
    }
}

/// The canonical key text of the JSON text `bytes`.
///
/// Errors: [`KeyTextRefusal::NotJson`] for bytes that are not strict JSON;
/// [`KeyTextRefusal::Kind`] for a value that is neither a JSON string nor a
/// signed 64-bit integer.
pub fn canonical_key_text(bytes: &[u8]) -> Result<CanonicalKeyText, KeyTextRefusal> {
    let value: Value = serde_json::from_slice(bytes).map_err(|cause| KeyTextRefusal::NotJson {
        cause: cause.to_string(),
    })?;
    if matches!(value, Value::Number(_)) {
        return canonical_number_key_text(bytes);
    }
    canonical_key_text_of_value(&value)
}

/// Classify a validated JSON number strictly from its original JSON text so
/// integers beyond `u64::MAX` remain `IntegerOutsideSigned64`, `-0` is
/// `NegativeZero`, and fractions/exponents are `NonIntegerNumber`.
fn canonical_number_key_text(bytes: &[u8]) -> Result<CanonicalKeyText, KeyTextRefusal> {
    let text = std::str::from_utf8(bytes)
        .map_err(|cause| KeyTextRefusal::NotJson {
            cause: cause.to_string(),
        })?
        .trim();
    if text.contains('.') || text.contains('e') || text.contains('E') {
        return Err(KeyTextRefusal::Kind {
            kind: KeyTextKind::NonIntegerNumber,
        });
    }
    if text == "-0" {
        return Err(KeyTextRefusal::Kind {
            kind: KeyTextKind::NegativeZero,
        });
    }
    match text.parse::<i64>() {
        Ok(integer) => Ok(CanonicalKeyText(integer.to_string().into_bytes())),
        Err(_) => Err(KeyTextRefusal::Kind {
            kind: KeyTextKind::IntegerOutsideSigned64,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_canonical_text_and_a_canonical_integer_are_their_own_bytes() {
        for (text, expected) in [
            (b"0".as_slice(), b"0".as_slice()),
            (b"-42".as_slice(), b"-42".as_slice()),
            (
                b"9223372036854775807".as_slice(),
                b"9223372036854775807".as_slice(),
            ),
            (
                b"-9223372036854775808".as_slice(),
                b"-9223372036854775808".as_slice(),
            ),
            (br#""tenant-7""#.as_slice(), br#""tenant-7""#.as_slice()),
        ] {
            let key = canonical_key_text(text).expect("a canonical key");
            assert_eq!(key.as_bytes(), expected, "{text:?}");
        }
    }

    #[test]
    fn another_spelling_of_one_value_has_the_one_canonical_key_text() {
        let escaped = canonical_key_text(br#""a\u0062""#).expect("a text key");
        assert_eq!(escaped.as_bytes(), br#""ab""#);
        let positive = canonical_key_text(b"0007");
        assert!(positive.is_err(), "leading zeros are not JSON");
    }

    #[test]
    fn every_kind_without_a_canonical_key_text_is_refused() {
        let cases: [(&[u8], KeyTextKind); 13] = [
            (b"1.5", KeyTextKind::NonIntegerNumber),
            (b"1.0", KeyTextKind::NonIntegerNumber),
            (b"1e2", KeyTextKind::NonIntegerNumber),
            (b"-0.0", KeyTextKind::NonIntegerNumber),
            (b"-0", KeyTextKind::NegativeZero),
            (b"9223372036854775808", KeyTextKind::IntegerOutsideSigned64),
            (b"18446744073709551616", KeyTextKind::IntegerOutsideSigned64),
            (b"-9223372036854775809", KeyTextKind::IntegerOutsideSigned64),
            (
                b"99999999999999999999999999999999",
                KeyTextKind::IntegerOutsideSigned64,
            ),
            (b"true", KeyTextKind::Boolean),
            (b"null", KeyTextKind::Null),
            (b"[1]", KeyTextKind::Array),
            (br#"{"tenant":"a"}"#, KeyTextKind::Object),
        ];
        for (text, kind) in cases {
            assert_eq!(
                canonical_key_text(text),
                Err(KeyTextRefusal::Kind { kind }),
                "{text:?}"
            );
        }
        assert!(matches!(
            canonical_key_text(b"{not json"),
            Err(KeyTextRefusal::NotJson { .. })
        ));
    }
}
