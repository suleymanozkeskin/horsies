//! The query parameters that take one value of a closed set. A text outside the set is refused in
//! one shape for every route: [`ApiError::query_value_not_accepted`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::de::value::{Error as TextError, StrDeserializer};
use serde::de::{DeserializeOwned, Error as _, IntoDeserializer, Visitor};
use serde::{forward_to_deserialize_any, Deserializer};

use super::common::ApiError;

/// Reads one name of an enum, and keeps the names that the enum accepts.
struct NameReader<'a> {
    raw: &'a str,
    accepted: &'a mut &'static [&'static str],
}

impl<'de> Deserializer<'de> for NameReader<'_> {
    type Error = TextError;

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, TextError> {
        Err(TextError::custom("the type is not an enum of names"))
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, TextError> {
        *self.accepted = variants;
        let name: StrDeserializer<'_, TextError> = self.raw.into_deserializer();
        visitor.visit_enum(name)
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option
        unit unit_struct newtype_struct seq tuple tuple_struct map struct identifier ignored_any
    }
}

/// The value of the enum `T` that `raw` names, by the stored names of `T`.
///
/// Errors: 400 `QUERY_VALUE_NOT_ACCEPTED` for a text that is no name of `T`.
pub(crate) fn value_by_name<T: DeserializeOwned>(
    parameter: &'static str,
    raw: &str,
) -> Result<T, ApiError> {
    let mut accepted: &'static [&'static str] = &[];
    let read = T::deserialize(NameReader {
        raw,
        accepted: &mut accepted,
    });
    assert!(
        !accepted.is_empty(),
        "the parameter {parameter} is read into a type that is no enum of names"
    );
    read.map_err(|_| ApiError::query_value_not_accepted(parameter, raw, accepted.to_vec()))
}

/// The value that `raw` names in `accepted`, for a type that has no stored names.
///
/// Errors: 400 `QUERY_VALUE_NOT_ACCEPTED` for a text that is not in `accepted`.
pub(crate) fn value_in<T: Copy>(
    parameter: &'static str,
    raw: &str,
    accepted: &[(&'static str, T)],
) -> Result<T, ApiError> {
    match accepted.iter().find(|(name, _)| *name == raw) {
        Some((_, value)) => Ok(*value),
        None => {
            let names = accepted.iter().map(|(name, _)| *name).collect();
            Err(ApiError::query_value_not_accepted(parameter, raw, names))
        }
    }
}

/// The stored names of the enum `T`, in the order of its variants.
#[cfg(test)]
pub(crate) fn names_of<T: DeserializeOwned>() -> &'static [&'static str] {
    let mut names: &'static [&'static str] = &[];
    let _no_name_is_empty = T::deserialize(NameReader {
        raw: "",
        accepted: &mut names,
    });
    assert!(!names.is_empty(), "the type is no enum of names");
    names
}

/// Asserts that each name of `accepted` is the name of its value: `LEFT_OUT` stands for `LeftOut`.
#[cfg(test)]
pub(crate) fn assert_names_fit<T: std::fmt::Debug>(accepted: &[(&'static str, T)]) {
    for (name, value) in accepted {
        let words = name.replace('_', "").to_lowercase();
        assert_eq!(format!("{value:?}").to_lowercase(), words, "{name}");
    }
}
