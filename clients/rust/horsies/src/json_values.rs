//! The plain JSON text of a user value: the one writer and the one reader of the client.
//!
//! Every value that the client gives to the core (an input, an output, a published or a recorded value, a signal
//! payload, a reply, the data of a declared error) is written here, and every value that comes back is read here. So
//! each one follows the strict JSON rules of a stored text: a float that is not finite is refused, never written as
//! `null`, and a value that was written reads back. An object keeps its members in the order in which the value gives
//! them, so two `HashMap`s with the same entries can have two texts.

use horsies_core::values::JsonText;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};

/// The stored JSON text of `value`, written by the strict writer of the core.
///
/// Errors: the text of why `value` has no such text: a float that is not finite (`NaN`, an infinity), a map key that
/// is no text, a repeated key, more levels than `horsies_core::values::MAX_JSON_DEPTH`, or a `Serialize` that fails.
/// Pure.
pub(crate) fn json_text_of<V: Serialize + ?Sized>(value: &V) -> Result<JsonText, String> {
    JsonText::of(&value).map_err(|refused| refused.to_string())
}

/// The bytes of [`json_text_of`]. Pure.
pub(crate) fn json_bytes_of<V: Serialize + ?Sized>(value: &V) -> Result<Vec<u8>, String> {
    json_text_of(value).map(|text| text.get().as_bytes().to_vec())
}

/// The value of the stored JSON text `bytes`.
///
/// `serde_json` refuses a text of more than 128 levels, and a stored text may have more. So a text that it refuses is
/// read again under the strict read rule of the core, which bounds the levels at
/// `horsies_core::values::MAX_JSON_DEPTH`. A text that reads the first time is read once.
///
/// Errors: the text of why `bytes` do not read as `V`. Pure.
pub(crate) fn value_of_json<V: DeserializeOwned>(bytes: &[u8]) -> Result<V, String> {
    let refused = match serde_json::from_slice::<V>(bytes) {
        Ok(value) => return Ok(value),
        Err(refused) => refused,
    };
    match std::str::from_utf8(bytes).map(JsonText::parse) {
        Ok(Ok(text)) => text.decode::<V>().map_err(|cause| cause.to_string()),
        Ok(Err(_)) | Err(_) => Err(refused.to_string()),
    }
}

/// Reads a member that may be absent (`#[serde(default, deserialize_with = "present")]`), and keeps a JSON `null` that
/// is there. The value of a run or a step of the type `()` is `null`, and `Option` alone reads it as an absent member.
///
/// Errors: the error of `V` for a member that is there. Pure.
pub(crate) fn present<'de, V: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<V>, D::Error> {
    V::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    /// A value of the levels that its number of nested lists gives.
    fn nested(levels: usize) -> serde_json::Value {
        (0..levels).fold(serde_json::json!(1), |inner, _| {
            serde_json::Value::Array(vec![inner])
        })
    }

    #[test]
    fn a_float_that_is_not_finite_has_no_text() {
        for refused in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(json_bytes_of(&refused).is_err(), "{refused}");
            assert!(json_bytes_of(&Some(vec![refused])).is_err(), "{refused}");
        }
        assert!(json_bytes_of(&f32::NAN).is_err());
    }

    /// A list of pairs that is written as an object: the order of the pairs is a part of the value.
    struct Pairs(Vec<(&'static str, i64)>);

    impl Serialize for Pairs {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_map(self.0.iter().copied())
        }
    }

    #[test]
    fn an_object_keeps_the_order_in_which_the_value_gives_its_members() {
        let text = r#"{"second":2,"first":{"b":1,"a":[{"z":0,"y":0}]}}"#;
        let value: serde_json::Value = value_of_json(text.as_bytes()).expect("reads");
        assert_eq!(json_text_of(&value).expect("writes").get(), text);
        assert_eq!(
            json_text_of(&Pairs(vec![("b", 1), ("a", 2)]))
                .expect("writes")
                .get(),
            r#"{"b":1,"a":2}"#
        );
    }

    #[test]
    fn a_map_key_that_is_no_text_has_no_text() {
        let map = HashMap::from([((1, 2), "pair")]);
        assert!(json_bytes_of(&map).is_err());
    }

    #[test]
    fn integers_of_every_width_read_back_with_every_digit() {
        let value = (u64::MAX, u128::MAX, i128::MIN, (1_i64 << 53) + 1);
        let bytes = json_bytes_of(&value).expect("writes");
        assert_eq!(
            value_of_json::<(u64, u128, i128, i64)>(&bytes).expect("reads"),
            value
        );
    }

    #[test]
    fn a_value_of_more_levels_than_the_default_limit_of_the_reader_reads_back() {
        let value = nested(200);
        let bytes = json_bytes_of(&value).expect("writes");
        assert_eq!(
            value_of_json::<serde_json::Value>(&bytes).expect("reads"),
            value
        );
    }

    /// A node value holds its value in the body of a later node, and where a program makes one for a check or a test.
    #[test]
    fn a_node_value_that_holds_its_value_follows_the_rules_of_every_user_value() {
        use crate::graph::NodeValue;
        use serde::de::IntoDeserializer;

        type Plain = serde::de::value::Error;
        let not_finite = <f64 as IntoDeserializer<'_, Plain>>::into_deserializer(f64::NAN);
        let price =
            NodeValue::<f64>::deserialize(not_finite).expect("holds each value of its type");
        assert!(json_bytes_of(&price).is_err());
        assert!(json_bytes_of(&[Some(price)]).is_err());

        let text = r#"{"b":2,"c":3,"a":1}"#;
        let stock: NodeValue<serde_json::Value> = value_of_json(text.as_bytes()).expect("reads");
        assert_eq!(json_text_of(&stock).expect("writes").get(), text);

        let written = json_bytes_of(&nested(200)).expect("writes");
        let page: NodeValue<serde_json::Value> = value_of_json(&written).expect("reads");
        assert_eq!(json_bytes_of(&page).expect("writes"), written);
    }

    #[test]
    fn a_text_that_is_no_value_of_the_type_is_refused_with_its_cause() {
        let refused = value_of_json::<u32>(b"\"seven\"").expect_err("a text is no number");
        assert!(refused.contains("invalid type"), "{refused}");
        assert!(value_of_json::<u32>(b"{").is_err());
        assert!(value_of_json::<u32>(&[0xff]).is_err());
    }
}
