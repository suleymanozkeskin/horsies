//! A JSON value kept as the text that it was read or written with.

use std::sync::Arc;

use bytes::Bytes;
use serde::de::{DeserializeOwned, Error as _};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use super::strict::{
    strict_text_of, strict_text_within, BoundedTextRefused, WriteBound, RAW_VALUE_TOKEN,
};
use super::strict_read::{text_shape, StrictJsonError, TextRule, TextShape};

/// A JSON value as the text that it was read or written with: a value that
/// user code built, such as the output of a child workflow.
///
/// Without the `arbitrary-precision` feature, `serde_json::Value` holds an
/// integer outside the `i64` and `u64` range as an `f64`. The text keeps
/// every digit, so [`JsonText::decode`] gives the value that the writer
/// stored (`u128::MAX`, `i64::MIN - 1`), as Python reads any integer.
///
/// The text passes the strict read rule of a stored text
/// ([`super::check_json_text`]): at most [`super::MAX_JSON_DEPTH`] levels,
/// no repeated key, no non-finite number. Two values are equal when they are
/// the same text.
///
/// It keeps its shape (its depth, and the first key that only the engine
/// writes), so the rules of a user value read no byte of it
/// ([`super::check_user_value_text`]). A clone shares the text.
#[derive(Debug, Clone)]
pub struct JsonText {
    text: Arc<String>,
    shape: TextShape,
}

impl JsonText {
    /// The value of the JSON text `text`, without the whitespace around it.
    ///
    /// The strict read rule is the only reader of the text: its bytes are kept
    /// as checked, so an object key that names a serde_json private token stays
    /// an ordinary key.
    ///
    /// Errors: the refusal of the strict read rule. Pure.
    pub fn parse(text: &str) -> Result<Self, StrictJsonError> {
        let shape = text_shape(text)?;
        Ok(Self {
            text: Arc::new(trimmed(text).to_owned()),
            shape,
        })
    }

    /// [`Self::parse`] of a text that the caller gives away: it keeps the
    /// buffer, and copies no byte of a text without whitespace before it.
    ///
    /// Errors: the refusal of the strict read rule. Pure.
    pub fn parse_owned(text: String) -> Result<Self, StrictJsonError> {
        let shape = text_shape(&text)?;
        Ok(Self {
            text: Arc::new(into_trimmed(text)),
            shape,
        })
    }

    /// The text of `value`, written by the core's strict writer
    /// ([`super::to_json_string`]): compact, each float as Python writes it,
    /// an integer of any width with all its digits.
    ///
    /// `rule`: what the text is, a value that user code built or a text of the
    /// engine. The writer keeps the rule while it writes, so the text is not
    /// read again.
    ///
    /// Errors: [`JsonTextRefused`]. Pure.
    pub fn of<T: Serialize>(value: &T, rule: TextRule) -> Result<Self, JsonTextRefused> {
        let (text, shape) = strict_text_of(value, rule)?;
        Ok(Self {
            text: Arc::new(into_trimmed(text)),
            shape,
        })
    }

    /// [`Self::of`] within `bound`: the writer stops at the limit, and tells
    /// how far it is.
    ///
    /// Errors: [`BoundedTextRefused`].
    pub fn of_bounded<T: Serialize>(
        value: &T,
        rule: TextRule,
        bound: WriteBound,
    ) -> Result<Self, BoundedTextRefused> {
        let (text, shape) = strict_text_within(value, rule, bound)?;
        Ok(Self {
            text: Arc::new(into_trimmed(text)),
            shape,
        })
    }

    /// The text of a value that the engine builds with `serde_json::json!`
    /// from texts, integers and booleans, such as the `data` of a library
    /// error.
    ///
    /// Panics: when the value does not write as strict JSON, a defect of the
    /// engine code that built it. Pure.
    pub(crate) fn of_engine_value(value: &serde_json::Value) -> Self {
        Self::of(value, TextRule::Stored)
            .expect("a value that the engine builds writes as strict JSON")
    }

    /// A member or an element of a text that passed the strict read rule:
    /// the part passes the rule too. Reads the part for its shape. Pure.
    pub(crate) fn of_checked_part(part: &str) -> Self {
        Self::parse(part).expect("a part of a text that passed the strict read rule passes it")
    }

    /// The text of the value.
    pub fn get(&self) -> &str {
        &self.text
    }

    /// The bytes of the text. Copies them only when another clone of this
    /// text is alive.
    pub fn into_bytes(self) -> Vec<u8> {
        Arc::unwrap_or_clone(self.text).into_bytes()
    }

    /// The bytes of the text, shared with this text: no copy.
    pub(crate) fn shared_bytes(&self) -> Bytes {
        Bytes::from_owner(SharedText(Arc::clone(&self.text)))
    }

    /// The depth of the text, and the first key of it that only the engine
    /// writes.
    pub(super) fn shape(&self) -> &TextShape {
        &self.shape
    }

    /// Decode the value as `T` from its text. The strict read rule bounds the
    /// depth of the text, so serde_json's own limit of 128 levels is off, as
    /// in [`super::from_json_str`].
    ///
    /// Errors: the `serde_json::Error` of a text that does not decode as `T`.
    /// Pure.
    pub fn decode<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        super::decode_checked(serde_json::Deserializer::from_str(self.get()))
    }
}

/// The owner of the bytes of [`JsonText::shared_bytes`].
struct SharedText(Arc<String>);

impl AsRef<[u8]> for SharedText {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// Why a value does not become a [`JsonText`].
#[derive(Debug, thiserror::Error)]
pub enum JsonTextRefused {
    /// The value does not write as JSON: a non-finite float, a map key that
    /// is not a text, or a `Serialize` impl that fails.
    #[error("the value does not write as JSON: {0}")]
    NotJsonNative(serde_json::Error),
    /// The written text breaks the strict read rule: nested deeper than
    /// [`super::MAX_JSON_DEPTH`] levels, an integer of more than
    /// [`super::MAX_INT_DIGITS`] digits, or a repeated key.
    #[error("the written value breaks the strict read rule: {0}")]
    NotStrictJson(StrictJsonError),
}

impl PartialEq for JsonText {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl Eq for JsonText {}

impl std::fmt::Display for JsonText {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.get())
    }
}

/// Writes the text as it is, as the raw JSON value it holds.
impl Serialize for JsonText {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut raw = serializer.serialize_struct(RAW_VALUE_TOKEN, 1)?;
        raw.serialize_field(RAW_VALUE_TOKEN, self.get())?;
        raw.end()
    }
}

/// Reads the text of the value under the strict read rule of a stored text.
/// serde_json's reader gives the text, and so does a `serde_json::Value`
/// (which already holds a wide integer as an `f64`). A deserializer that
/// buffers the value (`#[serde(flatten)]`, an untagged or an internally
/// tagged enum) gives no text, and the read fails.
impl<'de> Deserialize<'de> for JsonText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        Self::parse_owned(String::from(Box::<str>::from(raw))).map_err(D::Error::custom)
    }
}

/// `text` without the JSON whitespace around it, in the same buffer. Pure.
fn into_trimmed(mut text: String) -> String {
    let length = trimmed(&text).len();
    if length < text.len() {
        let start = text.len() - text.trim_start_matches([' ', '\t', '\n', '\r']).len();
        text.truncate(start + length);
        text.drain(..start);
    }
    text
}

/// `text` without the JSON whitespace around it. Pure.
fn trimmed(text: &str) -> &str {
    text.trim_matches([' ', '\t', '\n', '\r'])
}

#[cfg(test)]
mod tests {
    use super::{JsonText, JsonTextRefused, TextRule};

    const U128_MAX_TEXT: &str = "340282366920938463463374607431768211455";
    const BELOW_I64_MIN_TEXT: &str = "-9223372036854775809";

    #[test]
    fn an_integer_outside_i64_and_u64_keeps_its_digits_and_decodes() {
        let wide = JsonText::parse(U128_MAX_TEXT).unwrap();
        assert_eq!(wide.get(), U128_MAX_TEXT);
        assert_eq!(wide.decode::<u128>().unwrap(), u128::MAX);
        let below = JsonText::parse(BELOW_I64_MIN_TEXT).unwrap();
        assert_eq!(below.get(), BELOW_I64_MIN_TEXT);
        assert_eq!(below.decode::<i128>().unwrap(), i128::from(i64::MIN) - 1);
    }

    #[test]
    fn the_text_is_kept_without_the_whitespace_around_it() {
        let value = JsonText::parse(" {\"a\": [1e-05, 2]}\n").unwrap();
        assert_eq!(value.get(), "{\"a\": [1e-05, 2]}");
        assert_eq!(value, JsonText::parse("{\"a\": [1e-05, 2]}").unwrap());
        assert_ne!(value, JsonText::parse("{\"a\":[1e-05,2]}").unwrap());
    }

    #[test]
    fn a_text_that_breaks_the_strict_read_rule_is_refused() {
        for text in ["", "NaN", r#"{"a":1,"a":2}"#, "[1] [2]", "1e400"] {
            assert!(JsonText::parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_value_writes_with_every_digit_of_a_wide_integer() {
        let written = JsonText::of(
            &(u128::MAX, i128::from(i64::MIN) - 1, 1e-5),
            TextRule::Stored,
        )
        .unwrap();
        assert_eq!(
            written.get(),
            format!("[{U128_MAX_TEXT},{BELOW_I64_MIN_TEXT},1e-05]")
        );
        assert!(matches!(
            JsonText::of(&f64::NAN, TextRule::Stored),
            Err(JsonTextRefused::NotJsonNative(_))
        ));
        let mut deep = serde_json::json!(1);
        for _ in 0..=crate::core::codec::MAX_JSON_DEPTH {
            deep = serde_json::Value::Array(vec![deep]);
        }
        assert!(matches!(
            JsonText::of(&deep, TextRule::Stored),
            Err(JsonTextRefused::NotStrictJson(_))
        ));
    }

    #[test]
    fn a_strict_value_whose_object_key_names_a_serde_json_private_token_reads() {
        let text = concat!(
            r#"{"euue":{"__buintin_ta*+s,EdSSSSSde":{"$serde_json::private::RawValue":"RUN_EXPIRED"},"#,
            r#""ook*************ode__nds":86400.0},"message":"pausoped_w"}"#
        );
        let value = JsonText::parse(text).expect("strict JSON reads as one value");
        assert_eq!(value.get(), text);
        assert_eq!(serde_json::to_string(&value).unwrap(), text);
    }

    #[test]
    fn a_value_serializes_as_its_text_and_reads_back() {
        let text = format!(r#"{{"wide":{U128_MAX_TEXT},"below":[{BELOW_I64_MIN_TEXT}]}}"#);
        let value = JsonText::parse(&text).unwrap();
        assert_eq!(serde_json::to_string(&value).unwrap(), text);
        let back: JsonText = serde_json::from_str(&text).unwrap();
        assert_eq!(back, value);
        assert!(serde_json::from_str::<JsonText>(r#"{"a":1,"a":2}"#).is_err());
    }
}
